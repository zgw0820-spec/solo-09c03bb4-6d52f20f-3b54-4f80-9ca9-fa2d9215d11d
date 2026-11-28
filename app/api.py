"""Client-facing block API with primary/replica write routing.

Contract
--------
``PUT /blocks/{block_no}`` writes exactly 4096 bytes together with a
caller-supplied ``request_id``.  The request id is both the idempotency key
and the ordering key: the service allocates an *acceptance sequence* the
first time it sees the id, **before** trying any path, and every re-send
reuses that sequence.  Hence "later-accepted write wins; a late, older
write must not overwrite it" holds regardless of how long a path took.

Routing
-------
Try the primary path; on timeout, connection failure or 503, try the
replica.  If both time out, the outcome is *unknown* (HTTP 504): the write
may still land later, and the same block can immediately accept a new
write.  A late arrival of the older write is then refused by the disk.

Re-send rules
-------------
* landed -> the original, byte-stable receipt is returned (HTTP 200);
* not landed and already superseded by a later-accepted write -> 409;
* still pending -> the write is retried with its original sequence;
* same request id but different bytes/blocks -> 409 conflict.

``GET /blocks/{block_no}`` reads through the primary, falling back to the
replica, and returns the payload plus the owning write's metadata.
"""

from __future__ import annotations

import asyncio
import os
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any, Optional

import httpx
from fastapi import FastAPI, HTTPException, Path, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from starlette.exceptions import HTTPException as StarletteHTTPException

from . import storage
from .fsutil import decode_b64, encode_b64


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    try:
        return int(raw) if raw else default
    except ValueError:
        return default


@dataclass
class RouteConfig:
    name: str
    url: str
    timeout_ms: int

    @property
    def timeout_s(self) -> float:
        return self.timeout_ms / 1000.0


class RuntimeConfig:
    def __init__(self) -> None:
        self.primary = RouteConfig(
            "primary",
            os.environ.get("PRIMARY_URL", "http://127.0.0.1:8201"),
            _env_int("PRIMARY_TIMEOUT_MS", 1000),
        )
        self.replica = RouteConfig(
            "replica",
            os.environ.get("REPLICA_URL", "http://127.0.0.1:8202"),
            _env_int("REPLICA_TIMEOUT_MS", 1000),
        )
        self._lock = asyncio.Lock()

    def routes(self) -> list[RouteConfig]:
        return [self.primary, self.replica]

    def public(self) -> dict[str, Any]:
        return {
            "primary": {"url": self.primary.url,
                        "timeout_ms": self.primary.timeout_ms},
            "replica": {"url": self.replica.url,
                        "timeout_ms": self.replica.timeout_ms},
        }

    async def set_timeouts(self, *, primary_timeout_ms: int,
                           replica_timeout_ms: int) -> dict[str, Any]:
        async with self._lock:
            self.primary.timeout_ms = primary_timeout_ms
            self.replica.timeout_ms = replica_timeout_ms
            return self.public()


config = RuntimeConfig()


@asynccontextmanager
async def lifespan(_: FastAPI):
    storage.init_store()
    yield


app = FastAPI(title="block-api (primary/replica)", lifespan=lifespan)


@app.exception_handler(StarletteHTTPException)
async def _flat_http_error(_: Request,
                           exc: StarletteHTTPException) -> JSONResponse:
    """Render structured error details at the top level of the JSON body.

    All errors returned by this API have a ``status`` field; ``detail`` is
    kept alongside for clients that expect FastAPI's default envelope.
    """

    if isinstance(exc.detail, dict):
        content = dict(exc.detail)
        content.setdefault("detail", exc.detail)
        return JSONResponse(status_code=exc.status_code, content=content,
                            headers=exc.headers)
    return JSONResponse(status_code=exc.status_code,
                        content={"status": "error", "detail": exc.detail},
                        headers=exc.headers)


class WriteBody(BaseModel):
    request_id: str = Field(min_length=1, max_length=256,
                            description="Idempotency and ordering key")
    data_b64: str = Field(description="Exactly 4096 bytes, base64 encoded")


class TimeoutBody(BaseModel):
    primary_timeout_ms: int = Field(ge=1, le=120_000)
    replica_timeout_ms: int = Field(ge=1, le=120_000)


class Attempt:
    """Outcome of one route attempt.

    ``outcome`` is one of ``committed``, ``superseded``, ``timeout``,
    ``down``, ``server_error``, ``conflict``, ``ok``, ``not_found``.
    """

    def __init__(self, route: str, outcome: str, elapsed_ms: float = 0.0,
                 payload: Optional[dict[str, Any]] = None,
                 message: str = "") -> None:
        self.route = route
        self.outcome = outcome
        self.elapsed_ms = elapsed_ms
        self.payload = payload or {}
        self.message = message

    def as_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "route": self.route,
            "outcome": self.outcome,
            "elapsed_ms": round(self.elapsed_ms, 2),
        }
        if self.message:
            out["message"] = self.message
        return out


# ---------------------------------------------------------------------------
# route calls


def _safe_json(response: httpx.Response) -> dict[str, Any]:
    try:
        data = response.json()
        return data if isinstance(data, dict) else {"body": data}
    except ValueError:
        return {"raw": response.text[:500]}


async def _classify(response: httpx.Response, name: str,
                    elapsed_ms: float) -> Attempt:
    if response.status_code == 409:
        return Attempt(name, "superseded", elapsed_ms, _safe_json(response))
    if response.status_code == 422:
        return Attempt(name, "conflict", elapsed_ms, _safe_json(response),
                       message="simulator rejected the request")
    if response.status_code == 503:
        return Attempt(name, "down", elapsed_ms, _safe_json(response),
                       message="path unavailable")
    if response.status_code >= 300:
        return Attempt(name, "server_error", elapsed_ms,
                       _safe_json(response),
                       message=f"HTTP {response.status_code}")
    return Attempt(name, "committed" if response.request.method == "PUT"
                   else "ok", elapsed_ms, _safe_json(response))


async def _request_route(client: httpx.AsyncClient, route: RouteConfig,
                         method: str, block_no: int,
                         body: Optional[dict[str, Any]]) -> Attempt:
    started = time.perf_counter()
    url = f"{route.url}/block/{block_no}"
    try:
        response = await client.request(
            method, url, json=body,
            timeout=httpx.Timeout(route.timeout_s))
    except httpx.TimeoutException as exc:
        return Attempt(route.name, "timeout",
                       (time.perf_counter() - started) * 1000,
                       message=f"{type(exc).__name__}: {exc}")
    except httpx.ConnectError as exc:
        return Attempt(route.name, "down",
                       (time.perf_counter() - started) * 1000,
                       message=str(exc))
    except httpx.TransportError as exc:
        # The request may or may not have been sent: treat as unknown.
        return Attempt(route.name, "timeout",
                       (time.perf_counter() - started) * 1000,
                       message=f"{type(exc).__name__}: {exc}")

    elapsed = (time.perf_counter() - started) * 1000
    if method == "GET" and response.status_code == 404:
        return Attempt(route.name, "not_found", elapsed, _safe_json(response))
    return await _classify(response, route.name, elapsed)


# ---------------------------------------------------------------------------
# response builders


def _committed_response(block_no: int, record: dict[str, Any],
                        receipt: dict[str, Any], *,
                        route: Optional[str], replayed: bool,
                        already_landed: bool,
                        attempts: list[Attempt]) -> dict[str, Any]:
    return {
        "status": "committed",
        "block_no": block_no,
        "request_id": record["request_id"],
        "accept_seq": int(record["accept_seq"]),
        "route": route,
        "replayed": replayed,
        "already_landed": already_landed,
        "receipt": receipt,
        "attempts": [a.as_dict() for a in attempts],
    }


def _superseded_response(block_no: int, record: dict[str, Any],
                         owner: dict[str, Any], *, route: Optional[str],
                         attempts: list[Attempt]) -> dict[str, Any]:
    return {
        "status": "superseded",
        "block_no": block_no,
        "request_id": record["request_id"],
        "accept_seq": int(record["accept_seq"]),
        "route": route,
        "superseded_by": {
            "request_id": owner.get("request_id"),
            "accept_seq": owner.get("accept_seq"),
            "committed_at": owner.get("committed_at"),
            "committed_by": owner.get("committed_by"),
        },
        "attempts": [a.as_dict() for a in attempts],
    }


def _failure_state(attempts: list[Attempt]) -> tuple[int, str]:
    """Map exhausted attempts to ``(http_status, peer_status)``.

    Any timeout means the write may have landed: outcome unknown (504).
    Having reached neither path at all (connection refused / 503) means the
    write definitely did not land: 503.
    """

    if any(a.outcome in ("timeout", "server_error") for a in attempts):
        return 504, "unknown"
    return 503, "unavailable"


def _integrity(payload: dict[str, Any]) -> JSONResponse:
    return JSONResponse(status_code=500, content=payload)


# ---------------------------------------------------------------------------
# endpoints


@app.get("/health")
async def health() -> dict[str, Any]:
    return {"status": "ok", **config.public()}


@app.get("/admin/config")
async def get_config() -> dict[str, Any]:
    return config.public()


@app.post("/admin/timeouts")
async def set_timeouts(body: TimeoutBody) -> dict[str, Any]:
    return await config.set_timeouts(
        primary_timeout_ms=body.primary_timeout_ms,
        replica_timeout_ms=body.replica_timeout_ms)


@app.get("/requests/{request_id}")
async def request_status(request_id: str) -> Any:
    """Inspect the durable outcome of a previously accepted request id."""

    record = await asyncio.to_thread(storage.load_request, request_id)
    if record is None:
        raise HTTPException(404, detail={"error": "unknown_request",
                                         "request_id": request_id})

    receipt = await asyncio.to_thread(storage.resolve_receipt, record)
    if receipt is not None:
        if (record.get("status") != "committed"
                or record.get("receipt") != receipt):
            await asyncio.to_thread(storage.mark_committed,
                                    request_id, receipt)
        return {
            "request_id": request_id,
            "block_no": int(record["block_no"]),
            "accept_seq": int(record["accept_seq"]),
            "status": "committed",
            "receipt": receipt,
        }

    outcome = await asyncio.to_thread(storage.classify_pending, record)
    if outcome == "superseded":
        owner = await asyncio.to_thread(storage.latest_meta,
                                        int(record["block_no"])) or {}
        await asyncio.to_thread(storage.mark_superseded, request_id, owner)
        return {
            "request_id": request_id,
            "block_no": int(record["block_no"]),
            "accept_seq": int(record["accept_seq"]),
            "status": "superseded",
            "superseded_by": {
                "request_id": owner.get("request_id"),
                "accept_seq": owner.get("accept_seq"),
            },
        }
    if outcome == "blocked":
        raise HTTPException(500, detail={
            "error": "integrity",
            "request_id": request_id,
            "message": "block ownership is inconsistent with the journal",
        })
    journal_status = record.get("status", "pending")
    status = journal_status if journal_status in (
        "pending", "unknown", "unavailable") else "pending"
    return {
        "request_id": request_id,
        "block_no": int(record["block_no"]),
        "accept_seq": int(record["accept_seq"]),
        "status": status,
        "last_error": record.get("last_error"),
        "attempts": record.get("attempts", []),
    }


@app.get("/blocks/{block_no}")
async def read_block(block_no: int = Path(ge=0)) -> Any:
    attempts: list[Attempt] = []
    async with httpx.AsyncClient(trust_env=False) as client:
        for route in config.routes():
            attempt = await _request_route(client, route, "GET", block_no, None)
            attempts.append(attempt)
            if attempt.outcome == "ok":
                data = attempt.payload
                data["route"] = route.name
                data["read_route"] = route.name
                data["attempts"] = [a.as_dict() for a in attempts]
                return JSONResponse(
                    status_code=200, content=data,
                    headers={
                        "X-Read-Route": route.name,
                        "X-Accept-Seq": str(data.get("accept_seq", "")),
                        "X-Content-Sha256": str(data.get("sha256", "")),
                    })
            if attempt.outcome == "not_found":
                continue
            # timeout / down / server_error: fall through to the other path.

    # Both paths read the *same* shared disk, so a single definitive 404 is
    # authoritative even if the other path is unreachable.
    if any(a.outcome == "not_found" for a in attempts):
        return JSONResponse(status_code=404, content={
            "status": "not_found",
            "block_no": block_no,
            "attempts": [a.as_dict() for a in attempts],
        })

    reachable_attempts = [a for a in attempts if a.outcome != "not_found"]
    http_status, status = _failure_state(reachable_attempts)
    return JSONResponse(status_code=http_status, content={
        "status": status,
        "block_no": block_no,
        "message": "no path returned a definitive block read",
        "attempts": [a.as_dict() for a in attempts],
    })


@app.put("/blocks/{block_no}")
async def write_block(body: WriteBody,
                      block_no: int = Path(ge=0)) -> Any:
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

    # 1. Acceptance order: allocated before any path is tried, reused forever.
    try:
        record = await asyncio.to_thread(
            storage.accept_write, block_no, body.request_id, payload)
    except storage.ConflictError as exc:
        raise HTTPException(409, detail={
            "status": "conflict",
            "error": "request_id_conflict",
            "request_id": body.request_id,
            "message": str(exc),
        }) from None

    # 2. Landed already? The original receipt wins, byte-for-byte.
    receipt = await asyncio.to_thread(storage.resolve_receipt, record)
    if receipt is not None:
        if (record.get("status") != "committed"
                or record.get("receipt") != receipt):
            await asyncio.to_thread(storage.mark_committed,
                                    record["request_id"], receipt)
        return _committed_response(block_no, record, receipt,
                                   route=None, replayed=True,
                                   already_landed=True, attempts=[])

    # 3. Not landed. Has a later-accepted write already taken the block?
    outcome = await asyncio.to_thread(storage.classify_pending, record)
    if outcome == "superseded":
        owner = await asyncio.to_thread(storage.latest_meta, block_no) or {}
        await asyncio.to_thread(storage.mark_superseded,
                                record["request_id"], owner)
        return JSONResponse(status_code=409,
                            content=_superseded_response(
                                block_no, record, owner, route=None,
                                attempts=[]))
    if outcome == "blocked":
        return _integrity({
            "status": "integrity_error",
            "request_id": record["request_id"],
            "message": "block ownership conflicts with the service journal",
        })

    # 4. Pending: try the primary, then the replica.
    attempts: list[Attempt] = []
    async with httpx.AsyncClient(trust_env=False) as client:
        for route in config.routes():
            attempt = await _request_route(
                client, route, "PUT", block_no, {
                    "request_id": record["request_id"],
                    "accept_seq": int(record["accept_seq"]),
                    "data_b64": encode_b64(payload),
                })
            attempts.append(attempt)

            if attempt.outcome == "committed":
                route_receipt = attempt.payload.get("receipt") or {}
                if route_receipt:
                    await asyncio.to_thread(storage.mark_committed,
                                            record["request_id"], route_receipt)
                return _committed_response(
                    block_no, record, route_receipt, route=route.name,
                    replayed=False,
                    already_landed=bool(attempt.payload.get("already_landed")),
                    attempts=attempts)

            if attempt.outcome == "superseded":
                # A newer write may own the block; but if an earlier attempt
                # of *this* request landed after all, its receipt still wins.
                late_receipt = await asyncio.to_thread(
                    storage.resolve_receipt, record)
                if late_receipt is not None:
                    await asyncio.to_thread(storage.mark_committed,
                                            record["request_id"], late_receipt)
                    return _committed_response(
                        block_no, record, late_receipt, route=route.name,
                        replayed=True, already_landed=True,
                        attempts=attempts)
                owner = await asyncio.to_thread(storage.latest_meta,
                                                block_no) or {}
                await asyncio.to_thread(storage.mark_superseded,
                                        record["request_id"], owner)
                return JSONResponse(
                    status_code=409,
                    content=_superseded_response(block_no, record, owner,
                                                 route=route.name,
                                                 attempts=attempts))

            if attempt.outcome == "conflict":
                # Our journal and the path disagree: integrity failure.
                await asyncio.to_thread(
                    storage.update_request, record["request_id"],
                    status="failure",
                    last_error="simulator_rejected_request",
                    attempts=[a.as_dict() for a in attempts])
                return _integrity({
                    "status": "integrity_error",
                    "request_id": record["request_id"],
                    "route": route.name,
                    "message": "write path rejected an accepted request",
                    "attempts": [a.as_dict() for a in attempts],
                })
            # timeout / down / server_error: fall through to the other path.

    # 5. Neither path gave a definitive answer.
    http_status, status = _failure_state(attempts)
    await asyncio.to_thread(
        storage.update_request, record["request_id"],
        status=("unknown" if status == "unknown" else "unavailable"),
        last_error="; ".join(f"{a.route}:{a.outcome}" for a in attempts),
        attempts=[a.as_dict() for a in attempts])
    return JSONResponse(status_code=http_status, content={
        "status": status,
        "block_no": block_no,
        "request_id": record["request_id"],
        "accept_seq": int(record["accept_seq"]),
        "message": (
            "the write may still land later; re-send the same request_id to "
            "obtain the original receipt or a superseded result"
        ),
        "attempts": [a.as_dict() for a in attempts],
    })
