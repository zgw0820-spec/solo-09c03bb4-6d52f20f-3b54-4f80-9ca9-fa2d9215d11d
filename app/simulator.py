"""HTTP write-path simulator.

Two instances (``primary`` / ``replica``) mount the same shared block disk.
Each is a dumb executor: it verifies the write against the service's durable
acceptance journal, commits under the per-block lock only if the write's
acceptance sequence is not older than the block owner's, and returns either
the original receipt or the superseding owner.

Delay knobs (set at boot or at runtime via ``POST /admin/delay``):

* ``write_delay_ms`` - sleep *before* touching the disk.  Creates writes
  still in flight after the caller has given up on this path.
* ``ack_delay_ms``   - sleep *after* the commit and its receipt are durable,
  before the HTTP response.  Creates commits whose acknowledgement is lost
  to a timeout.
* ``read_delay_ms``  - sleep before serving a read.
* ``down``           - fail writes and reads with 503 (a dead path).

The delay knobs are independent: a commit can land promptly yet be
acknowledged late, or be acknowledged promptly after a slow disk write.
"""

from __future__ import annotations

import asyncio
import os
import time
from contextlib import asynccontextmanager
from typing import Any, Optional

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from . import storage
from .fsutil import decode_b64, encode_b64
from .settings import PathSettings

NODE_NAME = os.environ.get("NODE_NAME", "simulator")
settings = PathSettings(NODE_NAME)


@asynccontextmanager
async def lifespan(_: FastAPI):
    storage.init_store()
    yield


app = FastAPI(title=f"block-path-simulator ({NODE_NAME})", lifespan=lifespan)


class WriteBody(BaseModel):
    request_id: str = Field(min_length=1, max_length=256)
    accept_seq: int = Field(ge=1)
    data_b64: str


class DelayBody(BaseModel):
    write_delay_ms: Optional[int] = Field(default=None, ge=0, le=120_000)
    ack_delay_ms: Optional[int] = Field(default=None, ge=0, le=120_000)
    read_delay_ms: Optional[int] = Field(default=None, ge=0, le=120_000)
    down: Optional[bool] = None


@app.get("/health")
async def health() -> dict[str, Any]:
    return {"status": "down" if settings.down else "ok", **settings.snapshot()}


@app.get("/admin/delay")
async def get_delay() -> dict[str, Any]:
    return settings.snapshot()


@app.post("/admin/delay")
async def set_delay(body: DelayBody) -> dict[str, Any]:
    return await settings.set(
        write_delay_ms=body.write_delay_ms,
        ack_delay_ms=body.ack_delay_ms,
        read_delay_ms=body.read_delay_ms,
        down=body.down,
    )


@app.post("/admin/reset")
async def reset_delay() -> dict[str, Any]:
    return await settings.reset()


@app.get("/block/{block_no}")
async def read_block(block_no: int) -> dict[str, Any]:
    if settings.down:
        raise HTTPException(503, detail={"error": "path_unavailable",
                                         "node": NODE_NAME})
    started = time.perf_counter()
    if settings.read_delay_ms:
        await asyncio.sleep(settings.read_delay_ms / 1000.0)
    try:
        result = await asyncio.to_thread(storage.read_block, block_no)
    except storage.DataCorruptionError as exc:
        raise HTTPException(500, detail={"error": "data_corruption",
                                         "message": str(exc)}) from exc
    if result is None:
        raise HTTPException(404, detail={"error": "block_not_found",
                                         "node": NODE_NAME})
    payload, meta = result
    return {
        "block_no": block_no,
        "node": NODE_NAME,
        "data_b64": encode_b64(payload),
        "sha256": meta["content_sha256"],
        "size": len(payload),
        "request_id": meta["request_id"],
        "accept_seq": meta["accept_seq"],
        "committed_at": meta["committed_at"],
        "committed_by": meta.get("committed_by"),
        "read_delay_ms": settings.read_delay_ms,
        "elapsed_ms": round((time.perf_counter() - started) * 1000, 2),
    }


@app.put("/block/{block_no}")
async def write_block(block_no: int, body: WriteBody) -> Any:
    if settings.down:
        raise HTTPException(503, detail={"error": "path_unavailable",
                                         "node": NODE_NAME})
    try:
        payload = decode_b64(body.data_b64)
    except ValueError:
        raise HTTPException(422, detail={"error": "bad_base64"}) from None
    if len(payload) != storage.BLOCK_SIZE:
        raise HTTPException(422, detail={
            "error": "bad_size",
            "expected": storage.BLOCK_SIZE,
            "actual": len(payload),
        })

    started = time.perf_counter()
    write_delay = settings.write_delay_ms
    if write_delay:
        # Slow disk write on this path: sleep before touching the disk.  A
        # request the caller has already abandoned will still land here.
        await asyncio.sleep(write_delay / 1000.0)

    status, info = await asyncio.to_thread(
        storage.commit_block,
        block_no,
        body.request_id,
        body.accept_seq,
        payload,
        node=NODE_NAME,
    )

    if status == "conflict":
        raise HTTPException(422, detail={
            "error": "request_conflict", "node": NODE_NAME, **info})

    out: dict[str, Any] = {
        "status": status,
        "node": NODE_NAME,
        "block_no": block_no,
        "request_id": body.request_id,
        "accept_seq": body.accept_seq,
        "write_delay_ms": write_delay,
        "commit_ms": round((time.perf_counter() - started) * 1000, 2),
    }
    if status == "committed":
        out["receipt"] = info["receipt"]
        out["already_landed"] = info["already_landed"]
    else:  # superseded
        out["superseded_by"] = {
            "request_id": info.get("request_id"),
            "accept_seq": info.get("accept_seq"),
            "committed_at": info.get("committed_at"),
        }

    ack_delay = settings.ack_delay_ms
    if ack_delay:
        # The commit and its receipt are already durable; the caller may
        # time out before this response is produced.
        await asyncio.sleep(ack_delay / 1000.0)
    out["ack_delay_ms"] = ack_delay
    out["elapsed_ms"] = round((time.perf_counter() - started) * 1000, 2)

    if status == "superseded":
        return JSONResponse(status_code=409, content=out)
    return out


@app.get("/state/block/{block_no}")
async def block_state(block_no: int) -> dict[str, Any]:
    meta = await asyncio.to_thread(storage.latest_meta, block_no)
    return {"block_no": block_no, "owner": meta}
