"""Thread-safe monotonic-clock Token Bucket rate limiter."""

from __future__ import annotations

import threading
import time
from collections.abc import Callable


class TokenBucket:
    """Rate limiter permitting controlled bursts up to `capacity` tokens."""

    def __init__(
        self,
        capacity: float,
        refill_rate: float,
        *,
        initial_tokens: float | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        if refill_rate <= 0:
            raise ValueError("refill_rate must be positive")
        if initial_tokens is not None and not (0 <= initial_tokens <= capacity):
            raise ValueError("initial_tokens must be between 0 and capacity")

        self.capacity = float(capacity)
        self.refill_rate = float(refill_rate)
        self._clock = clock
        self._tokens = float(capacity if initial_tokens is None else initial_tokens)
        self._last_refill = self._clock()
        self._lock = threading.Lock()

    def _refill_locked(self, now: float) -> None:
        elapsed = now - self._last_refill
        if elapsed > 0:
            self._tokens = min(self.capacity, self._tokens + elapsed * self.refill_rate)
            self._last_refill = now

    def allow(self, tokens: float = 1.0) -> bool:
        """Consume `tokens` if available and return True; otherwise leave balance unchanged."""
        if tokens <= 0:
            raise ValueError("tokens must be positive")
        if tokens > self.capacity:
            return False

        with self._lock:
            self._refill_locked(self._clock())
            if self._tokens >= tokens:
                self._tokens -= tokens
                return True
            return False

    def time_until_available(self, tokens: float = 1.0) -> float:
        """Return seconds until `tokens` can be consumed (0.0 if ready now)."""
        if tokens <= 0:
            raise ValueError("tokens must be positive")
        if tokens > self.capacity:
            raise ValueError("requested tokens exceed bucket capacity")

        with self._lock:
            self._refill_locked(self._clock())
            deficit = tokens - self._tokens
            return 0.0 if deficit <= 0 else deficit / self.refill_rate

    @property
    def available_tokens(self) -> float:
        with self._lock:
            self._refill_locked(self._clock())
            return self._tokens


def _demo() -> None:
    bucket = TokenBucket(capacity=3, refill_rate=2.0)
    for req in range(1, 6):
        allowed = bucket.allow()
        wait = 0.0 if allowed else bucket.time_until_available()
        status = "ALLOW" if allowed else f"DENY (retry in {wait:.2f}s)"
        print(f"Request #{req}: {status}")


if __name__ == "__main__":
    _demo()
