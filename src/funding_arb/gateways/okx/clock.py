"""OKX server clock anchored to monotonic time, shared by REST and WS signing."""

import time
from datetime import datetime, timezone


class OkxServerClock:
    def __init__(self) -> None:
        self._server_ms: int | None = None
        self._monotonic_ms = 0
        self.last_sync_ms: int | None = None
        self.offset_ms = 0
        self.rtt_ms = 0

    @staticmethod
    def monotonic_ms() -> int:
        return time.monotonic_ns() // 1_000_000

    def update(self, server_ms: int, started_ms: int, finished_ms: int) -> None:
        """Use the request midpoint to compensate for round-trip latency."""
        self.rtt_ms = finished_ms - started_ms
        self._server_ms = server_ms + self.rtt_ms // 2
        self._monotonic_ms = finished_ms
        self.last_sync_ms = finished_ms
        self.offset_ms = self._server_ms - time.time_ns() // 1_000_000

    def now_ms(self) -> int:
        if self._server_ms is None:
            return time.time_ns() // 1_000_000
        return self._server_ms + self.monotonic_ms() - self._monotonic_ms

    def iso_timestamp(self) -> str:
        seconds, millis = divmod(self.now_ms(), 1000)
        return datetime.fromtimestamp(seconds, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S") + f".{millis:03d}Z"

    def ws_timestamp(self) -> str:
        return str(self.now_ms() // 1000)
