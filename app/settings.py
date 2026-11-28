"""Per-path delay and availability settings for the write-path simulators."""

from __future__ import annotations

import asyncio
import os
from typing import Any, Optional


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    try:
        return int(raw) if raw else default
    except ValueError:
        return default


class PathSettings:
    """Runtime-tunable behaviour of one write path."""

    def __init__(self, node: str) -> None:
        self.node = node
        self.write_delay_ms = _env_int("WRITE_DELAY_MS", 0)
        self.ack_delay_ms = _env_int("ACK_DELAY_MS", 0)
        self.read_delay_ms = _env_int("READ_DELAY_MS", 0)
        self.down = os.environ.get("SIM_DOWN", "0") == "1"
        self._lock = asyncio.Lock()

    def snapshot(self) -> dict[str, Any]:
        return {
            "node": self.node,
            "write_delay_ms": self.write_delay_ms,
            "ack_delay_ms": self.ack_delay_ms,
            "read_delay_ms": self.read_delay_ms,
            "down": self.down,
        }

    async def set(self, *, write_delay_ms: Optional[int] = None,
                  ack_delay_ms: Optional[int] = None,
                  read_delay_ms: Optional[int] = None,
                  down: Optional[bool] = None) -> dict[str, Any]:
        """Update only the fields that were supplied."""

        async with self._lock:
            if write_delay_ms is not None:
                self.write_delay_ms = write_delay_ms
            if ack_delay_ms is not None:
                self.ack_delay_ms = ack_delay_ms
            if read_delay_ms is not None:
                self.read_delay_ms = read_delay_ms
            if down is not None:
                self.down = down
            return self.snapshot()

    async def reset(self) -> dict[str, Any]:
        async with self._lock:
            self.write_delay_ms = 0
            self.ack_delay_ms = 0
            self.read_delay_ms = 0
            self.down = False
            return self.snapshot()
