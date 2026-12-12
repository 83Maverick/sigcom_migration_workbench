"""A small thread-safe rate limiter shared by every loader that writes to the same target."""
from __future__ import annotations

import threading
import time


class RateLimiter:
    """Allows at most ``rate`` calls per second across all threads (smooth, not bursty)."""

    def __init__(self, rate: float):
        self.interval = 1.0 / rate if rate and rate > 0 else 0.0
        self._next = 0.0
        self._lock = threading.Lock()

    def acquire(self) -> None:
        if not self.interval:
            return
        with self._lock:
            now = time.monotonic()
            wait = self._next - now
            self._next = max(now, self._next) + self.interval
        if wait > 0:
            time.sleep(wait)
