"""Token-bucket rate limiter and quota budget tracker."""

from __future__ import annotations

import time
from collections.abc import Callable

from source_kit.errors import QuotaExhaustedError


class TokenBucket:
    """Thread-safe-enough deterministic token bucket with injectable clock & sleeper."""

    def __init__(
        self,
        *,
        rate_per_s: float,
        burst: int = 1,
        clock: Callable[[], float] | None = None,
        sleeper: Callable[[float], None] | None = None,
    ) -> None:
        self.rate_per_s = rate_per_s
        self.capacity = float(max(1, burst))
        self.tokens = self.capacity
        self._clock = clock or time.monotonic
        self._sleep = sleeper or time.sleep
        self._last = self._clock()

    def acquire(self) -> None:
        now = self._clock()
        elapsed = max(0.0, now - self._last)
        self.tokens = min(self.capacity, self.tokens + elapsed * self.rate_per_s)
        self._last = now
        if self.tokens < 1.0:
            wait_s = (1.0 - self.tokens) / self.rate_per_s
            self._sleep(wait_s)
            self.tokens = 0.0
            self._last = self._clock()
        else:
            self.tokens -= 1.0


class QuotaBudget:
    """Pre-flight quota counter preventing over-budget vendor calls."""

    def __init__(self, max_calls: int | None = None) -> None:
        self.max_calls = max_calls
        self.used = 0

    def reserve(self, cost: int = 1) -> None:
        if self.max_calls is not None and (self.used + cost) > self.max_calls:
            raise QuotaExhaustedError(
                f"Run quota budget exhausted ({self.used}/{self.max_calls} calls used)"
            )
        self.used += cost
