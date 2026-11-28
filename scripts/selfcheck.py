#!/usr/bin/env python3
"""Live self-check against a running stack (compose or scripts/selfcheck.sh).

Exercises, in order:
  1. flat write + read-back through the primary
  2. primary write timeout -> replica failover
  3. read failover when the primary is slow
  4. both paths timeout -> 504 unknown; newer write wins; old re-send 409
  5. ack delayed past the timeout -> 504 unknown; re-send returns original receipt
  6. same request id, different content -> 409 conflict
  7. late old write refused by the disk itself (direct simulator call)
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import sys
import time
from typing import Any

import httpx

BLOCK = 4096
FAILURES: list[str] = []


def payload(tag: str) -> bytes:
    body = f"{tag}|".encode()
    return (body * ((BLOCK // len(body)) + 1))[:BLOCK]


def b64(data: bytes) -> str:
    return base64.b64encode(data).decode()


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def check(name: str, condition: bool, detail: str = "") -> None:
    status = "PASS" if condition else "FAIL"
    print(f"  [{status}] {name}" + (f" -- {detail}" if detail else ""))
    if not condition:
        FAILURES.append(name)


def put(api: str, block: int, rid: str, data: bytes,
        timeout: float = 10.0) -> httpx.Response:
    return httpx.put(f"{api}/blocks/{block}",
                     json={"request_id": rid, "data_b64": b64(data)},
                     timeout=timeout)


def get_block(api: str, block: int) -> httpx.Response:
    return httpx.get(f"{api}/blocks/{block}", timeout=10.0)


def admin(url: str, payload: dict[str, Any]) -> dict[str, Any]:
    response = httpx.post(f"{url}/admin/delay", json=payload, timeout=3)
    response.raise_for_status()
    return response.json()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--api", default="http://localhost:8080")
    parser.add_argument("--primary", default="http://localhost:8201")
    parser.add_argument("--replica", default="http://localhost:8202")
    args = parser.parse_args()
    api, primary, replica = args.api, args.primary, args.replica

    print(f"stack: api={api} primary={primary} replica={replica}\n")

    for url in (primary, replica):
        admin(url, {"write_delay_ms": 0, "ack_delay_ms": 0,
                    "read_delay_ms": 0, "down": False})
    httpx.post(f"{api}/admin/timeouts",
               json={"primary_timeout_ms": 1000, "replica_timeout_ms": 1000},
               timeout=3)

    # 1 -- flat write/read --------------------------------------------------
    print("1) write 4 KiB with request id, read back")
    data = payload(f"sc-plain-{time.time()}")
    r = put(api, 100, f"sc-plain-{time.time_ns()}", data)
    check("write committed", r.status_code == 200 and r.json()["status"] == "committed",
          f"HTTP {r.status_code} route={r.json().get('route')}")
    check("receipt checksum", r.json()["receipt"]["content_sha256"] == sha(data))
    check("receipt size is 4096", r.json()["receipt"]["size"] == BLOCK)
    block = r.json()["block_no"]
    read = get_block(api, block)
    check("read payload equals write",
          read.status_code == 200
          and base64.b64decode(read.json()["data_b64"]) == data,
          f"sha {sha(data)[:16]}")
    check("read reports same accept_seq",
          read.json().get("accept_seq") == r.json()["accept_seq"])

    # 2 -- failover ---------------------------------------------------------
    print("2) primary write timeout -> replica")
    admin(primary, {"write_delay_ms": 2500})
    data = payload("sc-failover")
    r = put(api, 101, f"sc-fail-{time.time_ns()}", data)
    body = r.json()
    routes = {a["route"]: a["outcome"] for a in body.get("attempts", [])}
    check("replica served the write",
          r.status_code == 200 and body.get("route") == "replica", json.dumps(routes))
    check("primary timed out first", routes.get("primary") == "timeout")
    read = get_block(api, 101)
    check("read-back matches", base64.b64decode(read.json()["data_b64"]) == data)
    check("replica owns the block", read.json().get("committed_by") == "replica")
    time.sleep(3.0)
    read = get_block(api, 101)
    check("late primary attempt did not alter content",
          base64.b64decode(read.json()["data_b64"]) == data
          and read.json()["request_id"] == body["request_id"])
    admin(primary, {"write_delay_ms": 0})

    # 3 -- read failover ----------------------------------------------------
    print("3) slow primary read -> replica read")
    admin(primary, {"read_delay_ms": 2500})
    read = get_block(api, 101)
    check("read fell over to replica",
          read.status_code == 200 and read.json().get("read_route") == "replica",
          str(read.json().get("attempts")))
    admin(primary, {"read_delay_ms": 0})

    # 4 -- both timeout + newer write wins ---------------------------------
    print("4) both paths time out -> 504 unknown; newer write wins")
    httpx.post(f"{api}/admin/timeouts",
               json={"primary_timeout_ms": 300, "replica_timeout_ms": 300},
               timeout=3)
    admin(primary, {"write_delay_ms": 1500})
    admin(replica, {"write_delay_ms": 1500})
    old = payload("sc-old")
    old_id = f"sc-old-{time.time_ns()}"
    r = put(api, 102, old_id, old)
    check("outcome unknown (504)", r.status_code == 504, f"HTTP {r.status_code}")
    check("status is unknown", r.json().get("status") == "unknown")
    old_seq = r.json()["accept_seq"]
    admin(primary, {"write_delay_ms": 0})
    admin(replica, {"write_delay_ms": 0})
    new = payload("sc-new")
    new_id = f"sc-new-{time.time_ns()}"
    fresh = put(api, 102, new_id, new)
    check("newer write committed", fresh.status_code == 200)
    check("newer write has later sequence",
          fresh.json()["accept_seq"] > old_seq)
    time.sleep(2.5)
    read = get_block(api, 102)
    check("block holds the newer write",
          base64.b64decode(read.json()["data_b64"]) == new
          and read.json()["request_id"] == new_id)
    resend = put(api, 102, old_id, old)
    check("old re-send reports superseded",
          resend.status_code == 409
          and resend.json().get("status") == "superseded",
          f"HTTP {resend.status_code}")
    check("superseded_by names the newer write",
          resend.json().get("superseded_by", {}).get("request_id") == new_id)
    again = put(api, 102, new_id, new)
    check("newer re-send returns original receipt",
          again.status_code == 200
          and again.json()["receipt"] == fresh.json()["receipt"]
          and again.json()["replayed"] is True)
    httpx.post(f"{api}/admin/timeouts",
               json={"primary_timeout_ms": 1000, "replica_timeout_ms": 1000},
               timeout=3)

    # 5 -- delayed ack past timeout ----------------------------------------
    print("5) commit lands, ack delayed past timeout -> original receipt on re-send")
    admin(primary, {"ack_delay_ms": 2500})
    admin(replica, {"ack_delay_ms": 2500})
    late = payload("sc-ack")
    late_id = f"sc-ack-{time.time_ns()}"
    r = put(api, 103, late_id, late)
    check("distant ack -> 504 unknown", r.status_code == 504, f"HTTP {r.status_code}")
    time.sleep(0.3)
    resend = put(api, 103, late_id, late)
    check("re-send recovers committed state",
          resend.status_code == 200 and resend.json()["replayed"] is True,
          f"HTTP {resend.status_code}")
    status = httpx.get(f"{api}/requests/{late_id}", timeout=5)
    check("status endpoint agrees",
          status.status_code == 200 and status.json()["status"] == "committed")
    check("recovered receipt request id",
          status.json()["receipt"]["request_id"] == late_id)
    admin(primary, {"ack_delay_ms": 0})
    admin(replica, {"ack_delay_ms": 0})

    # 6 -- idempotency conflict --------------------------------------------
    print("6) same request id, different content -> 409 conflict")
    cid = f"sc-conflict-{time.time_ns()}"
    ok = put(api, 104, cid, payload("sc-conflict-a"))
    bad = put(api, 104, cid, payload("sc-conflict-b"))
    check("first write committed", ok.status_code == 200)
    check("different content conflicts",
          bad.status_code == 409 and bad.json().get("status") == "conflict")
    same = put(api, 104, cid, payload("sc-conflict-a"))
    check("same content replays original receipt",
          same.status_code == 200 and same.json()["replayed"] is True
          and same.json()["receipt"] == ok.json()["receipt"])

    # 7 -- disk refuses out-of-order write directly ------------------------
    print("7) late older write refused by the shared disk itself")
    oid = f"sc-direct-old-{time.time_ns()}"
    admin(primary, {"down": True})
    admin(replica, {"down": True})
    accepted = put(api, 105, oid, payload("sc-direct-old"))
    oseq = accepted.json()["accept_seq"]
    admin(primary, {"down": False})
    admin(replica, {"down": False})
    nid = f"sc-direct-new-{time.time_ns()}"
    landed = put(api, 105, nid, payload("sc-direct-new"))
    check("newer write landed", landed.status_code == 200)
    direct = httpx.put(
        f"{primary}/block/105",
        json={"request_id": oid, "accept_seq": oseq,
              "data_b64": b64(payload("sc-direct-old"))},
        timeout=5,
    )
    check("direct late write refused (409 superseded)",
          direct.status_code == 409
          and direct.json().get("status") == "superseded",
          f"HTTP {direct.status_code}")
    final = get_block(api, 105)
    check("disk content is the newer write",
          base64.b64decode(final.json()["data_b64"]) == payload("sc-direct-new")
          and final.json()["request_id"] == nid)

    print()
    if FAILURES:
        print(f"FAILED: {len(FAILURES)} check(s): {', '.join(FAILURES)}")
        return 1
    print("ALL CHECKS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
