"""End-to-end tests: service in-process, both path simulators as real
uvicorn processes, all sharing one data directory.

This mirrors the Docker Compose topology: two independent simulator
processes sharing one block disk, and a service that keeps its durable
acceptance journal on the same directory.  The tests drive only the public
HTTP API (plus the simulators' admin/state endpoints for delay control and
independent verification).
"""

from __future__ import annotations

import base64
import hashlib
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any, Iterator

import httpx
import pytest
import uvicorn

BLOCK = 4096


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def payload(tag: str) -> bytes:
    body = f"{tag}|".encode()
    repeated = (body * ((BLOCK // len(body)) + 1))[:BLOCK]
    return repeated


def b64(data: bytes) -> str:
    return base64.b64encode(data).decode()


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def wait_ready(url: str, timeout: float = 8.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if httpx.get(f"{url}/health", timeout=0.3).status_code == 200:
                return
        except Exception:  # noqa: BLE001 - not up yet
            pass
        time.sleep(0.03)
    raise RuntimeError(f"{url} did not become ready")


class ApiServer:
    def __init__(self, app: Any, port: int) -> None:
        self.port = port
        self.server = uvicorn.Server(uvicorn.Config(
            app, host="127.0.0.1", port=port, log_level="warning",
            lifespan="on", timeout_keep_alive=5))
        self.thread = threading.Thread(target=self.server.run, daemon=True)
        self.thread.start()

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def stop(self) -> None:
        self.server.should_exit = True
        self.thread.join(timeout=5)


def start_simulator(name: str, port: int, data_root: str,
                    env_extra: dict[str, str]) -> subprocess.Popen[bytes]:
    env = dict(os.environ)
    env.update({
        "DATA_ROOT": data_root,
        "NODE_NAME": name,
        "PYTHONPATH": f"{os.getcwd()}:{env.get('PYTHONPATH', '')}",
        **env_extra,
    })
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.simulator:app",
         "--host", "127.0.0.1", "--port", str(port),
         "--log-level", "warning", "--timeout-keep-alive", "5"],
        env=env, cwd=os.getcwd(),
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    wait_ready(f"http://127.0.0.1:{port}")
    return proc


@pytest.fixture(scope="session")
def stack() -> Iterator[dict[str, Any]]:
    port_primary, port_replica, port_api = free_port(), free_port(), free_port()
    data_root = tempfile.mkdtemp(prefix="blockstore-")

    os.environ["DATA_ROOT"] = data_root
    os.environ["PRIMARY_URL"] = f"http://127.0.0.1:{port_primary}"
    os.environ["REPLICA_URL"] = f"http://127.0.0.1:{port_replica}"
    os.environ["PRIMARY_TIMEOUT_MS"] = "1000"
    os.environ["REPLICA_TIMEOUT_MS"] = "1000"

    import app.api as api_module

    primary = start_simulator("primary", port_primary, data_root, {})
    replica = start_simulator("replica", port_replica, data_root, {})
    api = ApiServer(api_module.app, port_api)
    wait_ready(api.url)

    yield {
        "api": api.url,
        "primary": f"http://127.0.0.1:{port_primary}",
        "replica": f"http://127.0.0.1:{port_replica}",
        "data_root": data_root,
    }

    api.stop()
    for proc in (primary, replica):
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()


@pytest.fixture(autouse=True)
def reset_delays(stack: dict[str, Any]) -> Iterator[None]:
    for url in (stack["primary"], stack["replica"]):
        httpx.post(f"{url}/admin/reset", timeout=2)
    yield
    for url in (stack["primary"], stack["replica"]):
        httpx.post(f"{url}/admin/reset", timeout=2)


def set_delay(url: str, **values: Any) -> dict[str, Any]:
    response = httpx.post(f"{url}/admin/delay", json=values, timeout=2)
    assert response.status_code == 200, response.text
    return response.json()


def put(api: str, block_no: int, request_id: str, data: bytes,
        timeout: float = 10.0) -> httpx.Response:
    return httpx.put(
        f"{api}/blocks/{block_no}",
        json={"request_id": request_id, "data_b64": b64(data)},
        timeout=timeout,
    )


def get_block(api: str, block_no: int, timeout: float = 10.0) -> httpx.Response:
    return httpx.get(f"{api}/blocks/{block_no}", timeout=timeout)


def read_payload(response: httpx.Response) -> bytes:
    assert response.status_code == 200, response.text
    return base64.b64decode(response.json()["data_b64"].encode())


# ---------------------------------------------------------------------------
# basic API behaviour


def test_write_then_read(stack: dict[str, Any]) -> None:
    api = stack["api"]
    data = payload("hello")
    response = put(api, 11, "req-11-a", data)
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["status"] == "committed"
    assert body["route"] == "primary"
    assert body["replayed"] is False
    assert body["receipt"]["content_sha256"] == sha(data)
    assert body["receipt"]["size"] == BLOCK

    read = get_block(api, 11)
    assert read_payload(read) == data
    assert read.json()["accept_seq"] == body["accept_seq"]
    assert read.json()["read_route"] == "primary"
    assert read.headers["X-Read-Route"] == "primary"
    assert read.headers["X-Content-Sha256"] == sha(data)


def test_write_rejects_non_4k(stack: dict[str, Any]) -> None:
    api = stack["api"]
    response = put(api, 12, "req-12-short", b"x" * 100)
    assert response.status_code == 422
    # Rejected before acceptance: no journal entry was created.
    assert httpx.get(f"{api}/requests/req-12-short",
                     timeout=2).status_code == 404


def test_read_missing_block(stack: dict[str, Any]) -> None:
    response = get_block(stack["api"], 999)
    assert response.status_code == 404
    assert response.json()["status"] == "not_found"


# ---------------------------------------------------------------------------
# failover


def test_primary_write_timeout_fails_over_to_replica(
        stack: dict[str, Any]) -> None:
    api, primary = stack["api"], stack["primary"]
    set_delay(primary, write_delay_ms=2500)
    data = payload("failover")

    response = put(api, 21, "req-21", data)
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["route"] == "replica"
    outcomes = {a["route"]: a["outcome"] for a in body["attempts"]}
    assert outcomes == {"primary": "timeout", "replica": "committed"}

    read = get_block(api, 21)
    assert read_payload(read) == data
    assert read.json()["committed_by"] == "replica"

    # The late primary attempt carries the same accepted request and
    # sequence, so it can only re-affirm the same content.
    time.sleep(3.2)
    read = get_block(api, 21)
    assert read_payload(read) == data
    assert read.json()["accept_seq"] == body["accept_seq"]
    assert read.json()["request_id"] == "req-21"


def test_read_falls_back_when_primary_slow(stack: dict[str, Any]) -> None:
    api, primary = stack["api"], stack["primary"]
    data = payload("readfail")
    assert put(api, 22, "req-22", data).status_code == 200

    set_delay(primary, read_delay_ms=2500)
    read = get_block(api, 22)
    assert read.status_code == 200
    assert read.json()["read_route"] == "replica"
    assert read_payload(read) == data
    assert read.json()["attempts"][0]["outcome"] == "timeout"


def test_both_paths_down_returns_unavailable_then_recoverable(
        stack: dict[str, Any]) -> None:
    api = stack["api"]
    set_delay(stack["primary"], down=True)
    set_delay(stack["replica"], down=True)
    response = put(api, 23, "req-23", payload("down"))
    assert response.status_code == 503, response.text
    body = response.json()
    assert body["status"] == "unavailable"
    assert {a["outcome"] for a in body["attempts"]} == {"down"}

    set_delay(stack["primary"], down=False)
    retry = put(api, 23, "req-23", payload("down"))
    assert retry.status_code == 200, retry.text
    assert retry.json()["accept_seq"] == body["accept_seq"]


# ---------------------------------------------------------------------------
# outcome unknown, late write vs newer write


def test_both_timeout_unknown_then_newer_write_wins(
        stack: dict[str, Any]) -> None:
    api, primary, replica = stack["api"], stack["primary"], stack["replica"]
    # Both commits stay in flight past a short service timeout budget:
    # primary attempt 0.3 s, replica attempt starts at ~0.3 s, 1.5 s disk
    # delay each -> the old writes land at ~1.5 s and ~1.8 s, long after
    # the 504 (at ~0.6 s) and after the newer write has landed.
    httpx.post(f"{api}/admin/timeouts",
               json={"primary_timeout_ms": 300, "replica_timeout_ms": 300},
               timeout=2)
    set_delay(primary, write_delay_ms=1500)
    set_delay(replica, write_delay_ms=1500)

    old_data = payload("old")
    response = put(api, 31, "req-31-old", old_data)
    assert response.status_code == 504, response.text
    body = response.json()
    assert body["status"] == "unknown"
    assert {a["outcome"] for a in body["attempts"]} == {"timeout"}

    # A newer write is accepted while both old attempts are still in flight.
    set_delay(primary, write_delay_ms=0)
    set_delay(replica, write_delay_ms=0)
    new_data = payload("new")
    fresh = put(api, 31, "req-31-new", new_data)
    assert fresh.status_code == 200, fresh.text
    assert fresh.json()["accept_seq"] > body["accept_seq"]

    # Let the late old writes wake up: they must be refused by the disk.
    time.sleep(2.5)
    read = get_block(api, 31)
    assert read_payload(read) == new_data
    assert read.json()["request_id"] == "req-31-new"
    assert read.json()["accept_seq"] == fresh.json()["accept_seq"]

    # Re-sending the never-landed old request reports superseded.
    resend = put(api, 31, "req-31-old", old_data)
    assert resend.status_code == 409, resend.text
    assert resend.json()["status"] == "superseded"
    assert resend.json()["superseded_by"]["request_id"] == "req-31-new"

    # Re-sending the newer request returns its original receipt unchanged.
    again = put(api, 31, "req-31-new", new_data)
    assert again.status_code == 200
    assert again.json()["receipt"] == fresh.json()["receipt"]
    assert again.json()["replayed"] is True

    httpx.post(f"{api}/admin/timeouts",
               json={"primary_timeout_ms": 1000, "replica_timeout_ms": 1000},
               timeout=2)


def test_disk_refuses_out_of_order_write_directly(
        stack: dict[str, Any]) -> None:
    """The shared disk itself refuses a late, older write.

    This is the guarantee source; it holds independently of which service
    path is in use, and across service restarts.
    """

    api, primary = stack["api"], stack["primary"]
    old_data, new_data = payload("old-direct"), payload("new-direct")

    # Accept the old request without letting it land (both paths offline).
    set_delay(stack["primary"], down=True)
    set_delay(stack["replica"], down=True)
    accepted = put(api, 32, "req-32-old", old_data)
    assert accepted.status_code == 503
    old_seq = accepted.json()["accept_seq"]
    set_delay(stack["primary"], down=False)
    set_delay(stack["replica"], down=False)

    # A newer request lands normally.
    landed = put(api, 32, "req-32-new", new_data)
    assert landed.status_code == 200, landed.text
    new_seq = landed.json()["accept_seq"]
    assert old_seq < new_seq

    # The delayed old write reaches the primary disk late: refused.
    late = httpx.put(
        f"{primary}/block/32",
        json={"request_id": "req-32-old", "accept_seq": old_seq,
              "data_b64": b64(old_data)},
        timeout=5,
    )
    assert late.status_code == 409, late.text
    assert late.json()["status"] == "superseded"
    assert late.json()["superseded_by"]["request_id"] == "req-32-new"
    assert read_payload(get_block(api, 32)) == new_data

    # Re-sending the never-landed old request now reports superseded.
    resend = put(api, 32, "req-32-old", old_data)
    assert resend.status_code == 409
    assert resend.json()["status"] == "superseded"


def test_ack_timeout_one_path_returns_original_receipt(
        stack: dict[str, Any]) -> None:
    api, primary, replica = stack["api"], stack["primary"], stack["replica"]
    set_delay(primary, ack_delay_ms=2500)  # commit lands; ack is late
    data = payload("ack-late")

    response = put(api, 41, "req-41", data)
    assert response.status_code == 200, response.text
    assert response.json()["route"] == "replica"
    first = response.json()["receipt"]

    time.sleep(3.0)
    resend = put(api, 41, "req-41", data)
    assert resend.status_code == 200, resend.text
    assert resend.json()["replayed"] is True
    assert resend.json()["receipt"] == first
    assert resend.json()["receipt"]["committed_at"] == first["committed_at"]


def test_ack_timeout_both_paths_unknown_then_receipt(
        stack: dict[str, Any]) -> None:
    api = stack["api"]
    set_delay(stack["primary"], ack_delay_ms=2500)
    set_delay(stack["replica"], ack_delay_ms=2500)
    data = payload("ack-both")

    response = put(api, 42, "req-42", data)
    assert response.status_code == 504, response.text
    assert response.json()["status"] == "unknown"

    # Both commits landed before their acks were lost; re-send recovers the
    # original receipt.
    time.sleep(0.3)
    resend = put(api, 42, "req-42", data)
    assert resend.status_code == 200, resend.text
    assert resend.json()["status"] == "committed"
    assert resend.json()["replayed"] is True
    assert resend.json()["receipt"]["request_id"] == "req-42"

    status = httpx.get(f"{api}/requests/req-42", timeout=5)
    assert status.status_code == 200
    assert status.json()["status"] == "committed"
    assert status.json()["receipt"] == resend.json()["receipt"]


# ---------------------------------------------------------------------------
# idempotency / ordering / conflict rules


def test_resend_same_id_different_content_conflicts(
        stack: dict[str, Any]) -> None:
    api = stack["api"]
    data = payload("conflict-a")
    first = put(api, 51, "req-51", data)
    assert first.status_code == 200, first.text

    second = put(api, 51, "req-51", payload("conflict-b"))
    assert second.status_code == 409
    assert second.json()["status"] == "conflict"
    assert second.json()["error"] == "request_id_conflict"

    again = put(api, 51, "req-51", data)
    assert again.status_code == 200
    assert again.json()["replayed"] is True
    assert again.json()["receipt"] == first.json()["receipt"]


def test_same_id_different_block_conflicts(stack: dict[str, Any]) -> None:
    api = stack["api"]
    assert put(api, 52, "req-52", payload("b1")).status_code == 200
    response = put(api, 53, "req-52", payload("b1"))
    assert response.status_code == 409
    assert response.json()["status"] == "conflict"


def test_later_accepted_write_wins_regardless_of_resend_order(
        stack: dict[str, Any]) -> None:
    api = stack["api"]
    first = put(api, 61, "req-61", payload("seq-a"))
    assert first.status_code == 200
    seq = first.json()["accept_seq"]
    second = put(api, 61, "req-61-different", payload("seq-b"))
    assert second.status_code == 200
    assert second.json()["accept_seq"] > seq

    resend = put(api, 61, "req-61", payload("seq-a"))
    assert resend.json()["accept_seq"] == seq
    assert resend.json()["replayed"] is True

    read = get_block(api, 61)
    assert read_payload(read) == payload("seq-b")
    assert read.json()["request_id"] == "req-61-different"


def test_both_paths_serve_identical_bytes_after_failover(
        stack: dict[str, Any]) -> None:
    api, primary, replica = stack["api"], stack["primary"], stack["replica"]
    set_delay(primary, write_delay_ms=2500)
    data = payload("consistent")
    assert put(api, 71, "req-71", data).status_code == 200
    time.sleep(3.2)
    for url in (primary, replica):
        direct = httpx.get(f"{url}/block/71", timeout=5)
        assert direct.status_code == 200
        assert base64.b64decode(direct.json()["data_b64"]) == data
        assert direct.json()["sha256"] == sha(data)
    read = get_block(api, 71)
    assert read_payload(read) == data
