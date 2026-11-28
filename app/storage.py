"""Shared-disk block store with acceptance-order write semantics.

The service allocates an *acceptance sequence* for every first-seen request
id, before any path attempt, and journals it under ``DATA_ROOT/state``.  The
two path simulators (``primary`` and ``replica``) mount the same directory
and are the only components that write ``DATA_ROOT/blocks``.  A simulator
verifies each write against the service journal and commits under a per-block
lock only when the request's acceptance sequence is not older than the
sequence of the block's current owner.  A late, slow write therefore can
never overwrite a newer write that already landed.

Receipts (``DATA_ROOT/state/receipts``) are written inside that same commit
critical section, after the block metadata is durable.  They are the durable
acknowledgement of a landed request: a write whose HTTP response was lost
can still be answered from the original receipt when the caller re-sends.

Layout::

    state/seq.json                     {"value": <highest allocated seq>}
    state/global.lock                  serialises journal / receipt writes
    state/requests/<h(req)>.json       acceptance journal entry per request id
    state/receipts/<h(req)>.json       original receipt for a landed request
    blocks/<n>/meta.json               metadata of the block's current owner
    blocks/<n>/<seq>-<sha>.bin         4096-byte payload version
    blocks/<n>/lock                    per-block commit lock

Payloads are content-versioned files referenced from ``meta.json``; both the
payload and the metadata are installed with fsync + atomic rename.  A reader
always validates the payload against the checksum in the metadata it read.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any, Optional

from .fsutil import (
    atomic_write_bytes,
    decode_b64,
    encode_b64,
    file_lock,
    read_json,
    sha256_hex,
    utc_now_iso,
    write_json,
)

BLOCK_SIZE = 4096
DEFAULT_DATA_ROOT = "/data"


class StoreError(Exception):
    """Base class for store errors."""


class ConflictError(StoreError):
    """The same request id was already accepted for different content."""


class DataCorruptionError(StoreError):
    """Persisted payload does not match its recorded checksum."""


# ---------------------------------------------------------------------------
# paths


def _root() -> Path:
    return Path(os.environ.get("DATA_ROOT", DEFAULT_DATA_ROOT))


def _request_key(request_id: str) -> str:
    return sha256_hex(request_id.encode("utf-8"))[:40]


def _state_dir() -> Path:
    return _root() / "state"


def _request_path(request_id: str) -> Path:
    return _state_dir() / "requests" / f"{_request_key(request_id)}.json"


def _receipt_path(request_id: str) -> Path:
    return _state_dir() / "receipts" / f"{_request_key(request_id)}.json"


def _seq_path() -> Path:
    return _state_dir() / "seq.json"


def _global_lock_path() -> Path:
    return _state_dir() / "global.lock"


def _block_dir(block_no: int) -> Path:
    return _root() / "blocks" / str(block_no)


def _block_meta_path(block_no: int) -> Path:
    return _block_dir(block_no) / "meta.json"


def _block_lock_path(block_no: int) -> Path:
    return _block_dir(block_no) / "lock"


def _payload_path(block_no: int, payload_file: str) -> Path:
    return _block_dir(block_no) / payload_file


def init_store() -> None:
    root = _root()
    (root / "state" / "requests").mkdir(parents=True, exist_ok=True)
    (root / "state" / "receipts").mkdir(parents=True, exist_ok=True)
    (root / "blocks").mkdir(parents=True, exist_ok=True)


# ---------------------------------------------------------------------------
# service-side acceptance journal


def load_request(request_id: str) -> Optional[dict[str, Any]]:
    return read_json(_request_path(request_id))


def load_receipt(request_id: str) -> Optional[dict[str, Any]]:
    return read_json(_receipt_path(request_id))


def latest_meta(block_no: int) -> Optional[dict[str, Any]]:
    return read_json(_block_meta_path(block_no))


def _next_seq_locked() -> int:
    counter = read_json(_seq_path()) or {"value": 0}
    value = int(counter.get("value", 0)) + 1
    write_json(_seq_path(), {"value": value})
    return value


def accept_write(block_no: int, request_id: str,
                 payload: bytes) -> dict[str, Any]:
    """Allocate (once) and return the acceptance journal entry for a write.

    The sequence is allocated before any write attempt and reused on every
    re-send, so ordering survives retries and route changes.  Raises
    ``ConflictError`` when the request id was previously accepted for a
    different block, a different payload, or a different size.
    """

    content_sha = sha256_hex(payload)
    with file_lock(_global_lock_path()):
        record = load_request(request_id)
        if record is not None:
            if (int(record.get("block_no", -1)) != block_no
                    or record.get("content_sha256") != content_sha
                    or int(record.get("size", -1)) != len(payload)):
                raise ConflictError(
                    f"request_id {request_id!r} was already accepted for "
                    f"block {record.get('block_no')} with different content"
                )
            return record

        # Crash recovery: a durable receipt can outlive a missing journal
        # entry if the service died between the commit and the journal write.
        receipt = load_receipt(request_id)
        if receipt is not None:
            if (int(receipt.get("block_no", -1)) != block_no
                    or receipt.get("content_sha256") != content_sha):
                raise ConflictError(
                    f"request_id {request_id!r} has a durable receipt for "
                    "different content"
                )
            record = {
                "request_id": request_id,
                "block_no": block_no,
                "content_sha256": content_sha,
                "size": len(payload),
                "accept_seq": int(receipt["accept_seq"]),
                "status": "committed",
                "created_at": receipt.get("committed_at", utc_now_iso()),
            }
            write_json(_request_path(request_id), record)
            return record

        seq = _next_seq_locked()
        record = {
            "request_id": request_id,
            "block_no": block_no,
            "content_sha256": content_sha,
            "size": len(payload),
            "accept_seq": seq,
            "status": "pending",
            "created_at": utc_now_iso(),
        }
        write_json(_request_path(request_id), record)
        return record


def update_request(request_id: str,
                   **changes: Any) -> Optional[dict[str, Any]]:
    """Re-read, update and persist a journal entry under the global lock."""

    with file_lock(_global_lock_path()):
        record = load_request(request_id)
        if record is None:
            return None
        record.update(changes)
        write_json(_request_path(request_id), record)
        return record


def append_attempt(request_id: str, attempt: dict[str, Any]) -> None:
    with file_lock(_global_lock_path()):
        record = load_request(request_id)
        if record is None:
            return
        attempts = list(record.get("attempts", []))
        attempts.append(attempt)
        record["attempts"] = attempts[-50:]
        write_json(_request_path(request_id), record)


def mark_committed(request_id: str, receipt: dict[str, Any]) -> None:
    update_request(request_id, status="committed", receipt=receipt)


def mark_superseded(request_id: str, owner: dict[str, Any]) -> None:
    update_request(
        request_id,
        status="superseded",
        superseded_by={
            "request_id": owner.get("request_id"),
            "accept_seq": owner.get("accept_seq"),
        },
    )


# ---------------------------------------------------------------------------
# receipt helpers


def receipt_body(meta: dict[str, Any]) -> dict[str, Any]:
    return {
        "receipt_version": 1,
        "request_id": meta["request_id"],
        "block_no": int(meta["block_no"]),
        "accept_seq": int(meta["accept_seq"]),
        "content_sha256": meta["content_sha256"],
        "size": int(meta["size"]),
        "committed_at": meta["committed_at"],
        "committed_by": meta.get("committed_by", "unknown"),
    }


def _receipt_matches(receipt: dict[str, Any],
                     record: dict[str, Any]) -> bool:
    return (
        int(receipt.get("accept_seq", -1)) == int(record["accept_seq"])
        and receipt.get("content_sha256") == record["content_sha256"]
        and int(receipt.get("block_no", -1)) == int(record["block_no"])
    )


def ensure_receipt(meta: dict[str, Any]) -> dict[str, Any]:
    """Return the original receipt for a landed write, creating it if absent.

    Creation is serialised by the global journal lock and is first-writer
    wins: an existing receipt is never replaced, so the "original receipt"
    remains byte-stable for the lifetime of the request.  The journal entry
    is updated under the same lock, so the service's view of "committed"
    can never lag a durable receipt by more than one file write.
    """

    existing = load_receipt(meta["request_id"])
    if existing is not None:
        return existing
    with file_lock(_global_lock_path()):
        existing = load_receipt(meta["request_id"])
        if existing is not None:
            return existing
        body = receipt_body(meta)
        write_json(_receipt_path(meta["request_id"]), body)
        record = load_request(meta["request_id"])
        if record is not None and _receipt_matches(body, record):
            record["status"] = "committed"
            record["receipt"] = body
            write_json(_request_path(meta["request_id"]), record)
        return body


def owner_meta_for(record: dict[str, Any]) -> Optional[dict[str, Any]]:
    """Block metadata when this request is the block's current owner."""

    meta = latest_meta(int(record["block_no"]))
    if meta is None:
        return None
    if (int(meta.get("accept_seq", -1)) != int(record["accept_seq"])
            or meta.get("request_id") != record["request_id"]
            or meta.get("content_sha256") != record["content_sha256"]):
        return None
    return meta


def resolve_receipt(record: dict[str, Any]) -> Optional[dict[str, Any]]:
    """Return the original receipt of an accepted write if it landed.

    The receipt file is authoritative.  Block metadata is the crash-safe
    fallback: a commit may persist metadata and die before the receipt, so an
    exact request/seq/hash match rebuilds the receipt with the original
    commit timestamp.
    """

    receipt = load_receipt(record["request_id"])
    if receipt is not None:
        return receipt if _receipt_matches(receipt, record) else None
    meta = owner_meta_for(record)
    if meta is None:
        return None
    return ensure_receipt(meta)


def classify_pending(record: dict[str, Any]) -> str:
    """Classify an accepted write that has no receipt.

    Returns ``landed`` (block metadata is owned by this request),
    ``superseded`` (a newer-accepted write owns the block), ``blocked``
    (same acceptance sequence but not our request: integrity failure) or
    ``writable`` (the block is absent or owned by an older write).
    """

    meta = latest_meta(int(record["block_no"]))
    if meta is None:
        return "writable"
    meta_seq = int(meta.get("accept_seq", -1))
    if meta_seq > int(record["accept_seq"]):
        return "superseded"
    if meta_seq == int(record["accept_seq"]):
        return "landed" if (
            meta.get("request_id") == record["request_id"]
            and meta.get("content_sha256") == record["content_sha256"]
        ) else "blocked"
    return "writable"


# ---------------------------------------------------------------------------
# simulator-side commit / read


def _payload_file_name(accept_seq: int, content_sha: str) -> str:
    return f"{int(accept_seq):010d}-{content_sha[:32]}.bin"


def _current_payload(block_no: int,
                     meta: dict[str, Any]) -> Optional[bytes]:
    name = meta.get("payload_file")
    if not name:
        return None
    try:
        return _payload_path(block_no, name).read_bytes()
    except FileNotFoundError:
        return None


def _cleanup_payloads(block_no: int, keep: str) -> None:
    directory = _block_dir(block_no)
    for entry in directory.glob("*.bin"):
        if entry.name != keep:
            try:
                entry.unlink()
            except FileNotFoundError:
                pass


def _land_payload(block_no: int, meta: dict[str, Any],
                  payload: bytes) -> None:
    """Ensure the payload referenced by ``meta`` is present and correct."""

    current = _current_payload(block_no, meta)
    if current is not None and sha256_hex(current) == meta["content_sha256"]:
        _cleanup_payloads(block_no, meta["payload_file"])
        return
    atomic_write_bytes(_payload_path(block_no, meta["payload_file"]), payload)
    _cleanup_payloads(block_no, meta["payload_file"])


def commit_block(block_no: int, request_id: str, accept_seq: int,
                 payload: bytes, *, node: str) -> tuple[str, dict[str, Any]]:
    """Attempt to land a write.

    Returns ``(status, info)``.  ``status`` is one of:

    ``committed``  - this write is (now) the block owner, or already was;
    ``superseded`` - a newer-accepted write already owns the block;
    ``conflict``   - the request does not match the service journal.
    """

    if len(payload) != BLOCK_SIZE:
        return "conflict", {"reason": "bad_size", "size": len(payload)}
    content_sha = sha256_hex(payload)

    record = load_request(request_id)
    if record is None:
        return "conflict", {"reason": "unknown_request"}
    if (int(record.get("block_no", -1)) != block_no
            or record.get("content_sha256") != content_sha
            or int(record.get("accept_seq", -1)) != int(accept_seq)):
        return "conflict", {"reason": "request_mismatch"}

    with file_lock(_block_lock_path(block_no)):
        meta = latest_meta(block_no)
        if meta is not None:
            meta_seq = int(meta["accept_seq"])
            if meta_seq > int(accept_seq):
                return "superseded", meta
            if meta_seq == int(accept_seq):
                if (meta.get("request_id") != request_id
                        or meta.get("content_sha256") != content_sha):
                    return "conflict", {"reason": "seq_owned_by_other_request",
                                        "owner": meta}
                # The same accepted write already landed, possibly through
                # the other path or during an earlier timed-out attempt.
                _land_payload(block_no, meta, payload)
                receipt = ensure_receipt(meta)
                return "committed", {"receipt": receipt, "already_landed": True,
                                     "meta": meta}

        # No metadata, or an older owner: this write may land.
        payload_file = _payload_file_name(accept_seq, content_sha)
        atomic_write_bytes(_payload_path(block_no, payload_file), payload)
        committed_at = utc_now_iso()
        meta = {
            "block_no": block_no,
            "request_id": request_id,
            "accept_seq": int(accept_seq),
            "content_sha256": content_sha,
            "size": len(payload),
            "payload_file": payload_file,
            "committed_at": committed_at,
            "committed_by": node,
        }
        write_json(_block_meta_path(block_no), meta)
        receipt = ensure_receipt(meta)
        _cleanup_payloads(block_no, payload_file)
        return "committed", {"receipt": receipt, "already_landed": False,
                             "meta": meta}


def read_block(block_no: int) -> Optional[tuple[bytes, dict[str, Any]]]:
    """Read a block and verify it against its metadata checksum."""

    with file_lock(_block_lock_path(block_no)):
        meta = latest_meta(block_no)
        if meta is None:
            return None
        payload = _current_payload(block_no, meta)
        if payload is None:
            raise DataCorruptionError(
                f"block {block_no} metadata references a missing payload")
        if len(payload) != BLOCK_SIZE:
            raise DataCorruptionError(
                f"block {block_no} holds {len(payload)} bytes, "
                f"expected {BLOCK_SIZE}")
        if sha256_hex(payload) != meta.get("content_sha256"):
            raise DataCorruptionError(
                f"block {block_no} checksum does not match metadata")
        return payload, meta


def decode_payload(data_b64: str) -> bytes:
    return decode_b64(data_b64)


__all__ = [
    "BLOCK_SIZE",
    "ConflictError",
    "DataCorruptionError",
    "StoreError",
    "accept_write",
    "append_attempt",
    "classify_pending",
    "commit_block",
    "decode_payload",
    "encode_b64",
    "ensure_receipt",
    "init_store",
    "latest_meta",
    "load_receipt",
    "load_request",
    "mark_committed",
    "mark_superseded",
    "owner_meta_for",
    "read_block",
    "resolve_receipt",
    "update_request",
]
