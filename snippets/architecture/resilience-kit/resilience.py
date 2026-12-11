"""Composable Resilience Kit: Circuit Breaker, Bulkhead, and Idempotency Store.

===============================================================================
WHY THIS MODULE EXISTS (LEARNING GUIDE)
===============================================================================
In real distributed systems, a single slow or failing downstream dependency
(like a payment gateway or third-party API) rarely fails politely. Instead:

  1. Threads pile up waiting on timeouts       -> solved by a BULKHEAD
  2. Callers keep hammering the broken service -> solved by a CIRCUIT BREAKER
  3. Clients retry ambiguous failures twice    -> solved by an IDEMPOTENCY STORE

Even more important than each individual pattern is THE ORDER they compose in:

    Caller
      │
      ▼
    [1. Idempotency Store]  <-- Outermost! If we ALREADY processed this exact
      │                         request key, return the cached result right away
      │                         — even if the downstream circuit is OPEN!
      ▼
    [2. Circuit Breaker]    <-- Next! If the downstream is known to be broken,
      │                         fail fast BEFORE consuming a scarce bulkhead slot.
      ▼
    [3. Bulkhead]           <-- Innermost! Caps how many live calls can hit the
      │                         downstream at the exact same moment.
      ▼
    Downstream Service

Everything in this file uses ONLY the Python standard library and accepts an
injectable monotonic clock so every timing edge case can be tested cleanly
without flaky `time.sleep()` calls.
"""

from __future__ import annotations

from collections.abc import Callable
from contextlib import contextmanager
from dataclasses import dataclass, field
from enum import Enum
import hashlib
import json
import threading
import time
from typing import Any, Generic, Iterator, TypeVar

T = TypeVar("T")


# =============================================================================
# CUSTOM EXCEPTIONS
# =============================================================================
# Giving each resilience layer its own exception lets callers react intelligently:
#   - CircuitOpenError        -> back off for `retry_after` seconds (HTTP 503)
#   - BulkheadFullError       -> shed load immediately (HTTP 429 / 503)
#   - IdempotencyInFlightError-> ask client to retry shortly (HTTP 409)
#   - IdempotencyConflictError-> client reused a key for a DIFFERENT payload (HTTP 422)


class ResilienceError(Exception):
    """Base class for all errors raised by the resilience layers."""


class CircuitOpenError(ResilienceError):
    """Raised when the Circuit Breaker refuses a call to protect a failing service."""

    def __init__(self, retry_after: float, message: str | None = None) -> None:
        self.retry_after = max(0.0, retry_after)
        super().__init__(
            message or f"Circuit is OPEN; retry after {self.retry_after:.2f}s"
        )


class BulkheadFullError(ResilienceError):
    """Raised when all concurrency slots in the Bulkhead are currently occupied."""


class IdempotencyInFlightError(ResilienceError):
    """Raised when another request with the SAME key is still executing right now."""


class IdempotencyConflictError(ResilienceError):
    """Raised when a client reuses an idempotency key with a DIFFERENT payload."""


# =============================================================================
# 1. CIRCUIT BREAKER
# =============================================================================
# Mental model: an electrical breaker in your home.
#
#   CLOSED    -- Normal traffic flows. Consecutive failures are counted.
#                Once failures hit `failure_threshold`, the breaker TRIPS to OPEN.
#
#   OPEN      -- Traffic is blocked immediately (fail fast!). No calls touch the
#                struggling downstream so it gets breathing room to recover.
#                After `recovery_timeout` seconds elapse, it transitions to HALF_OPEN.
#
#   HALF_OPEN -- Cautious probing! We allow at most `half_open_max_calls` trial
#                requests through at once.
#                  * If `half_open_max_calls` probes succeed -> reset to CLOSED.
#                  * If ANY probe fails -> immediately snap back to OPEN!
#
# Subtle production bug we explicitly prevent here:
#   If 50 threads arrive the exact millisecond `recovery_timeout` expires, a naive
#   breaker would let all 50 threads probe at once (a "thundering herd"). Tracking
#   `_half_open_in_flight` guarantees only `half_open_max_calls` probes get through.


class CircuitState(str, Enum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


class CircuitBreaker:
    """Thread-safe three-state Circuit Breaker backed by a monotonic clock."""

    def __init__(
        self,
        failure_threshold: int = 3,
        recovery_timeout: float = 5.0,
        half_open_max_calls: int = 1,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if failure_threshold < 1:
            raise ValueError("failure_threshold must be >= 1")
        if recovery_timeout <= 0:
            raise ValueError("recovery_timeout must be > 0")
        if half_open_max_calls < 1:
            raise ValueError("half_open_max_calls must be >= 1")

        self.failure_threshold = failure_threshold
        self.recovery_timeout = float(recovery_timeout)
        self.half_open_max_calls = half_open_max_calls
        # Always use a monotonic clock (never wall-clock time.time()) so NTP clock
        # adjustments can never accidentally freeze or skip a cooldown window.
        self._clock = clock

        # Internal state guarded by a single lock so state transitions are atomic.
        self._lock = threading.Lock()
        self._state = CircuitState.CLOSED
        self._consecutive_failures = 0
        self._opened_at: float | None = None
        self._half_open_in_flight = 0
        self._half_open_successes = 0

        # Counters for observability / live demos.
        self._total_allowed = 0
        self._total_rejected = 0
        self._total_trips = 0

    def _maybe_transition_to_half_open_locked(self, now: float) -> None:
        """Promote OPEN -> HALF_OPEN once the cooldown timer has elapsed."""
        if (
            self._state is CircuitState.OPEN
            and self._opened_at is not None
            and (now - self._opened_at) >= self.recovery_timeout
        ):
            self._state = CircuitState.HALF_OPEN
            self._half_open_in_flight = 0
            self._half_open_successes = 0

    def _before_call(self) -> bool:
        """Check whether a call is permitted. Returns True if this call is a HALF_OPEN probe."""
        with self._lock:
            now = self._clock()
            self._maybe_transition_to_half_open_locked(now)

            if self._state is CircuitState.OPEN:
                # Fail fast: compute exact remaining cooldown for Retry-After headers.
                elapsed = now - (self._opened_at or now)
                remaining = max(0.0, self.recovery_timeout - elapsed)
                self._total_rejected += 1
                raise CircuitOpenError(retry_after=remaining)

            if self._state is CircuitState.HALF_OPEN:
                # Only allow enough probes (in-flight + already succeeded) to satisfy
                # `half_open_max_calls`. Extra concurrent callers fail fast.
                if (self._half_open_in_flight + self._half_open_successes) >= self.half_open_max_calls:
                    self._total_rejected += 1
                    raise CircuitOpenError(
                        retry_after=0.5,
                        message="Circuit is HALF_OPEN and probe budget is already full",
                    )
                self._half_open_in_flight += 1
                self._total_allowed += 1
                return True

            # Normal CLOSED state: let traffic flow freely.
            self._total_allowed += 1
            return False

    def _on_success(self, is_probe: bool) -> None:
        """Record a healthy downstream response and close the circuit if probing succeeded."""
        with self._lock:
            if is_probe:
                self._half_open_in_flight = max(0, self._half_open_in_flight - 1)
                if self._state is CircuitState.HALF_OPEN:
                    self._half_open_successes += 1
                    # Enough consecutive probes succeeded: downstream looks healthy again!
                    if self._half_open_successes >= self.half_open_max_calls:
                        self._state = CircuitState.CLOSED
                        self._consecutive_failures = 0
                        self._opened_at = None
                        self._half_open_in_flight = 0
                        self._half_open_successes = 0
            elif self._state is CircuitState.CLOSED:
                # Any success in CLOSED resets the consecutive failure streak.
                self._consecutive_failures = 0

    def _on_failure(self, is_probe: bool) -> None:
        """Record a downstream failure and trip to OPEN when the threshold is reached."""
        with self._lock:
            now = self._clock()
            if is_probe:
                self._half_open_in_flight = max(0, self._half_open_in_flight - 1)
                # Even a single failed probe during HALF_OPEN means the downstream
                # is STILL unwell -> immediately reopen and restart the cooldown timer.
                if self._state is CircuitState.HALF_OPEN:
                    self._trip_open_locked(now)
                return

            if self._state is CircuitState.CLOSED:
                self._consecutive_failures += 1
                if self._consecutive_failures >= self.failure_threshold:
                    self._trip_open_locked(now)

    def _trip_open_locked(self, now: float) -> None:
        """Transition into OPEN and stamp the monotonic clock for cooldown tracking."""
        self._state = CircuitState.OPEN
        self._opened_at = now
        self._half_open_in_flight = 0
        self._half_open_successes = 0
        self._total_trips += 1

    def call(
        self,
        operation: Callable[[], T],
        *,
        is_failure: Callable[[Exception], bool] | None = None,
    ) -> T:
        """Execute `operation` guarded by the circuit breaker.

        Tip: `is_failure` lets you ignore client/business errors (e.g. HTTP 404
        or ValueError) so bad user input doesn't trip the breaker for everyone.
        By default, any raised Exception counts as a failure.
        """
        is_probe = self._before_call()
        try:
            result = operation()
        except Exception as exc:
            counts_as_failure = True if is_failure is None else is_failure(exc)
            if counts_as_failure:
                self._on_failure(is_probe)
            else:
                # If the exception was a benign business error (not a service outage),
                # release the probe slot without penalizing downstream health.
                self._on_success(is_probe)
            raise
        else:
            self._on_success(is_probe)
            return result

    @property
    def state(self) -> CircuitState:
        """Return the current state (evaluating cooldown expiry on read)."""
        with self._lock:
            self._maybe_transition_to_half_open_locked(self._clock())
            return self._state

    def reset(self) -> None:
        """Reset breaker back to a clean CLOSED state (useful for demos/tests)."""
        with self._lock:
            self._state = CircuitState.CLOSED
            self._consecutive_failures = 0
            self._opened_at = None
            self._half_open_in_flight = 0
            self._half_open_successes = 0
            self._total_allowed = 0
            self._total_rejected = 0
            self._total_trips = 0

    def snapshot(self) -> dict[str, Any]:
        """Return an inspection-friendly dictionary of live breaker state."""
        with self._lock:
            now = self._clock()
            self._maybe_transition_to_half_open_locked(now)
            retry_after = 0.0
            if self._state is CircuitState.OPEN and self._opened_at is not None:
                retry_after = max(0.0, self.recovery_timeout - (now - self._opened_at))
            return {
                "state": self._state.value,
                "consecutive_failures": self._consecutive_failures,
                "failure_threshold": self.failure_threshold,
                "recovery_timeout": self.recovery_timeout,
                "retry_after": round(retry_after, 2),
                "half_open_in_flight": self._half_open_in_flight,
                "half_open_successes": self._half_open_successes,
                "half_open_max_calls": self.half_open_max_calls,
                "total_allowed": self._total_allowed,
                "total_rejected": self._total_rejected,
                "total_trips": self._total_trips,
            }


# =============================================================================
# 2. BULKHEAD (CONCURRENCY ISOLATION)
# =============================================================================
# Mental model: watertight compartments inside a ship's hull.
#
# If one downstream dependency becomes painfully slow (say, taking 30s per call),
# without a Bulkhead it will eat EVERY worker thread in your server and bring down
# unrelated endpoints (health checks, login, search).
#
# A Bulkhead caps how many calls can execute concurrently inside a compartment.
# When all `max_concurrent` slots are full, extra requests either wait briefly
# (`acquire_timeout > 0`) or fail fast immediately (`acquire_timeout == 0`).


class Bulkhead:
    """Thread-safe concurrency limiter backed by a BoundedSemaphore."""

    def __init__(self, max_concurrent: int = 2, acquire_timeout: float = 0.0) -> None:
        if max_concurrent < 1:
            raise ValueError("max_concurrent must be >= 1")
        if acquire_timeout < 0:
            raise ValueError("acquire_timeout must be >= 0")

        self.max_concurrent = max_concurrent
        self.acquire_timeout = float(acquire_timeout)
        # BoundedSemaphore prevents accidental double-release bugs by raising
        # ValueError if release() is ever called more times than acquire().
        self._semaphore = threading.BoundedSemaphore(max_concurrent)
        self._stats_lock = threading.Lock()
        self._active = 0
        self._peak_active = 0
        self._total_accepted = 0
        self._total_rejected = 0

    @contextmanager
    def acquire(self) -> Iterator[None]:
        """Context manager that claims one concurrency slot and ALWAYS releases it."""
        # Non-blocking fail-fast when acquire_timeout == 0, otherwise wait up to timeout.
        if self.acquire_timeout == 0.0:
            acquired = self._semaphore.acquire(blocking=False)
        else:
            acquired = self._semaphore.acquire(blocking=True, timeout=self.acquire_timeout)

        if not acquired:
            with self._stats_lock:
                self._total_rejected += 1
            raise BulkheadFullError(
                f"Bulkhead saturated ({self.max_concurrent}/{self.max_concurrent} slots busy)"
            )

        with self._stats_lock:
            self._active += 1
            self._peak_active = max(self._peak_active, self._active)
            self._total_accepted += 1

        try:
            yield
        finally:
            # CRITICAL: release inside `finally` so exceptions NEVER leak a slot!
            with self._stats_lock:
                self._active -= 1
            self._semaphore.release()

    def call(self, operation: Callable[[], T]) -> T:
        """Run `operation` inside a guarded concurrency slot."""
        with self.acquire():
            return operation()

    def reset(self) -> None:
        """Reset observability counters (call when idle)."""
        with self._stats_lock:
            self._peak_active = self._active
            self._total_accepted = 0
            self._total_rejected = 0

    def snapshot(self) -> dict[str, Any]:
        """Return live bulkhead slot occupancy and counters."""
        with self._stats_lock:
            return {
                "max_concurrent": self.max_concurrent,
                "active": self._active,
                "available": self.max_concurrent - self._active,
                "peak_active": self._peak_active,
                "total_accepted": self._total_accepted,
                "total_rejected": self._total_rejected,
            }


# =============================================================================
# 3. IDEMPOTENCY STORE
# =============================================================================
# Mental model: a receipt book for write operations ("charge card $50").
#
# Network timeouts are ambiguous: did the server crash BEFORE charging the card,
# or AFTER charging the card while sending the response back? Clients MUST retry,
# so the server MUST guarantee retries do not apply the side effect twice.
#
# How production idempotency stores (e.g., Stripe's) work:
#   1. Client attaches a unique `Idempotency-Key` header per logical operation.
#   2. Before running, we atomically claim the key as `IN_PROGRESS` along with a
#      fingerprint (SHA-256 hash) of the request payload.
#   3. If the key is ALREADY `COMPLETED`:
#        - Same payload fingerprint -> return the stored result (`replayed=True`)!
#        - Different payload        -> raise IdempotencyConflictError (catch bugs!).
#   4. If the key is currently `IN_PROGRESS` on another thread:
#        - Raise IdempotencyInFlightError so two concurrent retries never double-charge.
#   5. If the operation FAILS with an exception:
#        - Delete the `IN_PROGRESS` claim so the client is free to retry later!


class _EntryStatus(str, Enum):
    IN_PROGRESS = "IN_PROGRESS"
    COMPLETED = "COMPLETED"


@dataclass
class _IdempotencyRecord:
    status: _EntryStatus
    fingerprint: str
    created_at: float
    expires_at: float
    value: Any = None


@dataclass(frozen=True)
class IdempotentResult(Generic[T]):
    """Wraps the operation's return value with whether it came from cache."""

    value: T
    replayed: bool
    key: str


def _fingerprint_payload(payload: Any) -> str:
    """Produce a deterministic SHA-256 hash for arbitrary JSON-serializable payloads."""
    encoded = json.dumps(payload, sort_keys=True, default=str).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()[:16]


class IdempotencyStore:
    """Thread-safe in-memory idempotency store with TTL and payload conflict detection."""

    def __init__(
        self,
        ttl_seconds: float = 30.0,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be > 0")

        self.ttl_seconds = float(ttl_seconds)
        self._clock = clock
        self._lock = threading.Lock()
        self._records: dict[str, _IdempotencyRecord] = {}
        self._total_fresh = 0
        self._total_replays = 0
        self._total_conflicts = 0

    def _evict_expired_locked(self, now: float) -> None:
        """Lazily remove completed records whose TTL has passed."""
        expired_keys = [
            key
            for key, record in self._records.items()
            if record.status is _EntryStatus.COMPLETED and now >= record.expires_at
        ]
        for key in expired_keys:
            del self._records[key]

    def execute(
        self,
        key: str,
        operation: Callable[[], T],
        *,
        payload: Any = None,
    ) -> IdempotentResult[T]:
        """Run `operation` at most once per `key` within `ttl_seconds`."""
        if not key or not key.strip():
            raise ValueError("idempotency key must be a non-empty string")

        fingerprint = _fingerprint_payload(payload)

        # Phase 1: Atomically inspect or reserve the key under the lock.
        with self._lock:
            now = self._clock()
            self._evict_expired_locked(now)

            existing = self._records.get(key)
            if existing is not None:
                # Guard against a classic client bug: accidentally reusing an old
                # idempotency key for a brand-new order or different dollar amount!
                if existing.fingerprint != fingerprint:
                    self._total_conflicts += 1
                    raise IdempotencyConflictError(
                        f"Key '{key}' was already used with a different payload"
                    )

                if existing.status is _EntryStatus.COMPLETED:
                    self._total_replays += 1
                    return IdempotentResult(value=existing.value, replayed=True, key=key)

                # Another thread claimed this key and hasn't finished yet.
                self._total_conflicts += 1
                raise IdempotencyInFlightError(
                    f"Key '{key}' is currently in flight; retry once it settles"
                )

            # Claim the key BEFORE releasing the lock so no racing thread can sneak in.
            self._records[key] = _IdempotencyRecord(
                status=_EntryStatus.IN_PROGRESS,
                fingerprint=fingerprint,
                created_at=now,
                expires_at=now + self.ttl_seconds,
            )

        # Phase 2: Run the actual operation OUTSIDE the lock so other keys aren't blocked.
        try:
            value = operation()
        except Exception:
            # IMPORTANT: On failure, release the IN_PROGRESS claim so a future retry
            # can attempt the operation again instead of being stuck forever.
            with self._lock:
                current = self._records.get(key)
                if current is not None and current.status is _EntryStatus.IN_PROGRESS:
                    del self._records[key]
            raise

        # Phase 3: Commit the completed result with a fresh TTL starting at completion.
        with self._lock:
            done_at = self._clock()
            self._records[key] = _IdempotencyRecord(
                status=_EntryStatus.COMPLETED,
                fingerprint=fingerprint,
                created_at=done_at,
                expires_at=done_at + self.ttl_seconds,
                value=value,
            )
            self._total_fresh += 1

        return IdempotentResult(value=value, replayed=False, key=key)

    def reset(self) -> None:
        """Clear all stored keys and counters."""
        with self._lock:
            self._records.clear()
            self._total_fresh = 0
            self._total_replays = 0
            self._total_conflicts = 0

    def snapshot(self) -> dict[str, Any]:
        """Return live entries and stats for inspection / UI rendering."""
        with self._lock:
            now = self._clock()
            self._evict_expired_locked(now)
            entries = [
                {
                    "key": key,
                    "status": record.status.value,
                    "fingerprint": record.fingerprint,
                    "ttl_remaining": round(max(0.0, record.expires_at - now), 1),
                    "value": record.value,
                }
                for key, record in self._records.items()
            ]
            return {
                "ttl_seconds": self.ttl_seconds,
                "active_keys": len(entries),
                "total_fresh": self._total_fresh,
                "total_replays": self._total_replays,
                "total_conflicts": self._total_conflicts,
                "entries": entries,
            }


# =============================================================================
# 4. COMPOSABLE RESILIENCE PIPELINE
# =============================================================================
# Wires the three primitives in the exact order that avoids wasted work:
#
#   IdempotencyStore (outer) -> CircuitBreaker (middle) -> Bulkhead (inner) -> fn
#
# Trace what happens in tricky scenarios:
#   - Retry of a succeeded call while Circuit is OPEN:
#       Idempotency hits cache at layer 1 and returns success WITHOUT touching
#       the OPEN circuit breaker!
#   - Brand-new call while Circuit is OPEN:
#       Idempotency claims key -> Circuit fails fast at layer 2 -> Bulkhead slot
#       is NEVER touched -> Idempotency deletes its IN_PROGRESS claim on unwind!
#   - Burst of 5 new calls when Bulkhead has 2 slots:
#       First 2 enter downstream; calls 3–5 fail fast at layer 3 with
#       BulkheadFullError. Note: Bulkhead rejections are OUR local load-shedding,
#       NOT downstream crashes, so we configure `is_failure` to avoid tripping
#       the Circuit Breaker on local BulkheadFullError!


@dataclass(frozen=True)
class PipelineOutcome(Generic[T]):
    """Rich outcome object returned by `ResiliencePipeline.execute`."""

    ok: bool
    value: T | None = None
    replayed: bool = False
    stopped_at: str = "downstream"  # idempotency | circuit_breaker | bulkhead | downstream
    error_type: str | None = None
    error_message: str | None = None
    duration_ms: float = 0.0
    key: str | None = None


class ResiliencePipeline:
    """Composes IdempotencyStore -> CircuitBreaker -> Bulkhead with clear tracing."""

    def __init__(
        self,
        *,
        circuit_breaker: CircuitBreaker | None = None,
        bulkhead: Bulkhead | None = None,
        idempotency_store: IdempotencyStore | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.circuit_breaker = circuit_breaker or CircuitBreaker(clock=clock)
        self.bulkhead = bulkhead or Bulkhead()
        self.idempotency_store = idempotency_store or IdempotencyStore(clock=clock)
        self._clock = clock
        self._history_lock = threading.Lock()
        self._history: list[dict[str, Any]] = []

    def execute(
        self,
        operation: Callable[[], T],
        *,
        idempotency_key: str | None = None,
        payload: Any = None,
    ) -> T:
        """Execute `operation` through Idempotency -> Circuit Breaker -> Bulkhead.

        Raises the underlying exception on failure (and records an observability
        trace event either way).
        """
        started = self._clock()

        def run_guarded() -> T:
            # Layer 2 (Circuit Breaker) wraps Layer 3 (Bulkhead).
            # Notice `is_failure`: a BulkheadFullError means WE shed load locally;
            # it does NOT prove the downstream is broken, so don't trip the circuit!
            return self.circuit_breaker.call(
                lambda: self.bulkhead.call(operation),
                is_failure=lambda exc: not isinstance(exc, BulkheadFullError),
            )

        try:
            if idempotency_key is not None:
                # Layer 1 (Idempotency) sits outermost so cached replays succeed even
                # when the circuit breaker is OPEN or the bulkhead is saturated.
                idem_result = self.idempotency_store.execute(
                    idempotency_key,
                    run_guarded,
                    payload=payload,
                )
                duration_ms = round((self._clock() - started) * 1000, 2)
                self._record_event(
                    PipelineOutcome(
                        ok=True,
                        value=idem_result.value,
                        replayed=idem_result.replayed,
                        stopped_at="idempotency" if idem_result.replayed else "downstream",
                        duration_ms=duration_ms,
                        key=idempotency_key,
                    )
                )
                return idem_result.value

            value = run_guarded()
            duration_ms = round((self._clock() - started) * 1000, 2)
            self._record_event(
                PipelineOutcome(
                    ok=True,
                    value=value,
                    replayed=False,
                    stopped_at="downstream",
                    duration_ms=duration_ms,
                )
            )
            return value
        except Exception as exc:
            duration_ms = round((self._clock() - started) * 1000, 2)
            layer = self._classify_error_layer(exc)
            self._record_event(
                PipelineOutcome(
                    ok=False,
                    stopped_at=layer,
                    error_type=type(exc).__name__,
                    error_message=str(exc),
                    duration_ms=duration_ms,
                    key=idempotency_key,
                )
            )
            raise

    @staticmethod
    def _classify_error_layer(exc: Exception) -> str:
        if isinstance(exc, (IdempotencyInFlightError, IdempotencyConflictError)):
            return "idempotency"
        if isinstance(exc, CircuitOpenError):
            return "circuit_breaker"
        if isinstance(exc, BulkheadFullError):
            return "bulkhead"
        return "downstream"

    def _record_event(self, outcome: PipelineOutcome[Any]) -> None:
        with self._history_lock:
            self._history.insert(
                0,
                {
                    "ok": outcome.ok,
                    "replayed": outcome.replayed,
                    "stopped_at": outcome.stopped_at,
                    "error_type": outcome.error_type,
                    "error_message": outcome.error_message,
                    "duration_ms": outcome.duration_ms,
                    "key": outcome.key,
                    "value": outcome.value,
                },
            )
            # Keep only the latest 30 events in memory.
            del self._history[30:]

    def reset(self) -> None:
        """Reset all three resilience primitives and clear event history."""
        self.circuit_breaker.reset()
        self.bulkhead.reset()
        self.idempotency_store.reset()
        with self._history_lock:
            self._history.clear()

    def snapshot(self) -> dict[str, Any]:
        """Return a unified snapshot of all layers plus recent execution traces."""
        with self._history_lock:
            history_copy = list(self._history)
        return {
            "circuit_breaker": self.circuit_breaker.snapshot(),
            "bulkhead": self.bulkhead.snapshot(),
            "idempotency": self.idempotency_store.snapshot(),
            "history": history_copy,
        }


# =============================================================================
# CLI QUICK WALKTHROUGH
# =============================================================================


def _cli_demo() -> None:
    """Run a quick terminal walkthrough showing all three layers in action."""
    clock_now = [0.0]

    def fake_clock() -> float:
        return clock_now[0]

    pipeline = ResiliencePipeline(
        circuit_breaker=CircuitBreaker(
            failure_threshold=2, recovery_timeout=5.0, clock=fake_clock
        ),
        bulkhead=Bulkhead(max_concurrent=2),
        idempotency_store=IdempotencyStore(ttl_seconds=30.0, clock=fake_clock),
        clock=fake_clock,
    )

    print("1) Fresh payment succeeds & caches under key 'pay-101':")
    print("   ->", pipeline.execute(lambda: {"tx": "ok-1"}, idempotency_key="pay-101", payload={"amt": 50}))

    print("2) Two downstream outages trip the Circuit Breaker to OPEN:")
    for i in range(1, 3):
        try:
            pipeline.execute(lambda: (_ for _ in ()).throw(RuntimeError("503 upstream")), idempotency_key=f"pay-fail-{i}")
        except RuntimeError as err:
            print(f"   -> Attempt {i} failed: {err} | breaker={pipeline.circuit_breaker.state.value}")

    print("3) Replay of 'pay-101' STILL SUCCEEDS even though Circuit Breaker is OPEN:")
    print("   ->", pipeline.execute(lambda: {"tx": "SHOULD_NOT_RUN"}, idempotency_key="pay-101", payload={"amt": 50}))

    print("4) Brand-new key 'pay-102' fails fast at Circuit Breaker:")
    try:
        pipeline.execute(lambda: {"tx": "blocked"}, idempotency_key="pay-102")
    except CircuitOpenError as err:
        print(f"   -> Blocked fast: {err}")

    print("5) After 5.0s cooldown, breaker probes in HALF_OPEN and recovers to CLOSED:")
    clock_now[0] += 5.0
    print("   -> Probe result:", pipeline.execute(lambda: {"tx": "recovered"}, idempotency_key="pay-102"))
    print("   -> Final breaker state:", pipeline.circuit_breaker.state.value)


if __name__ == "__main__":
    _cli_demo()
