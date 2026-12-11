"""Deterministic unit & fault-injection tests for the Composable Resilience Kit.

Every test below is written to double as executable documentation:
  - A `FakeClock` makes cooldown and TTL timing 100% deterministic (no sleeps!).
  - `threading.Barrier` / `threading.Event` deterministically trigger real
    concurrent races to verify thread safety in Bulkhead, CircuitBreaker,
    and IdempotencyStore.
"""

from __future__ import annotations

import sys
import threading
import unittest
from pathlib import Path

# Allow running tests both from this folder and via `scripts/run-tests.sh`.
sys.path.insert(0, str(Path(__file__).resolve().parent))

from resilience import (
    Bulkhead,
    BulkheadFullError,
    CircuitBreaker,
    CircuitOpenError,
    CircuitState,
    IdempotencyConflictError,
    IdempotencyInFlightError,
    IdempotencyStore,
    ResiliencePipeline,
)


class FakeClock:
    """Manual monotonic clock so tests can fast-forward time instantaneously."""

    def __init__(self, start: float = 1000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class CircuitBreakerTests(unittest.TestCase):
    def test_full_lifecycle_closed_to_open_to_half_open_to_closed(self) -> None:
        clock = FakeClock()
        breaker = CircuitBreaker(
            failure_threshold=2,
            recovery_timeout=5.0,
            half_open_max_calls=1,
            clock=clock,
        )

        # Starts healthy (CLOSED).
        self.assertEqual(breaker.state, CircuitState.CLOSED)
        self.assertEqual(breaker.call(lambda: "ok"), "ok")

        # Two consecutive failures trip the breaker to OPEN.
        for _ in range(2):
            with self.assertRaises(RuntimeError):
                breaker.call(lambda: (_ for _ in ()).throw(RuntimeError("boom")))

        self.assertEqual(breaker.state, CircuitState.OPEN)

        # While OPEN, calls fail fast WITHOUT invoking the downstream function.
        downstream_called = False

        def should_not_run() -> str:
            nonlocal downstream_called
            downstream_called = True
            return "nope"

        with self.assertRaises(CircuitOpenError) as ctx:
            breaker.call(should_not_run)
        self.assertFalse(downstream_called)
        self.assertAlmostEqual(ctx.exception.retry_after, 5.0)

        # Advance past recovery_timeout -> transitions to HALF_OPEN.
        clock.advance(5.0)
        self.assertEqual(breaker.state, CircuitState.HALF_OPEN)

        # A successful trial probe closes the circuit again.
        self.assertEqual(breaker.call(lambda: "recovered"), "recovered")
        self.assertEqual(breaker.state, CircuitState.CLOSED)

    def test_failed_half_open_probe_immediately_reopens_circuit(self) -> None:
        clock = FakeClock()
        breaker = CircuitBreaker(failure_threshold=1, recovery_timeout=4.0, clock=clock)

        with self.assertRaises(RuntimeError):
            breaker.call(lambda: (_ for _ in ()).throw(RuntimeError("down")))
        self.assertEqual(breaker.state, CircuitState.OPEN)

        # Wait out cooldown -> HALF_OPEN.
        clock.advance(4.0)
        self.assertEqual(breaker.state, CircuitState.HALF_OPEN)

        # Probe fails -> snaps straight back to OPEN with a fresh 4.0s cooldown.
        with self.assertRaises(RuntimeError):
            breaker.call(lambda: (_ for _ in ()).throw(RuntimeError("still down")))
        self.assertEqual(breaker.state, CircuitState.OPEN)
        self.assertAlmostEqual(breaker.snapshot()["retry_after"], 4.0)

    def test_half_open_prevents_thundering_herd_of_concurrent_probes(self) -> None:
        clock = FakeClock()
        breaker = CircuitBreaker(
            failure_threshold=1,
            recovery_timeout=2.0,
            half_open_max_calls=1,
            clock=clock,
        )

        # Trip to OPEN, then advance into HALF_OPEN.
        with self.assertRaises(RuntimeError):
            breaker.call(lambda: (_ for _ in ()).throw(RuntimeError("down")))
        clock.advance(2.0)

        probe_started = threading.Event()
        release_probe = threading.Event()

        def slow_probe() -> str:
            probe_started.set()
            release_probe.wait(timeout=2.0)
            return "probe-ok"

        probe_result: list[str] = []
        t = threading.Thread(target=lambda: probe_result.append(breaker.call(slow_probe)))
        t.start()
        self.assertTrue(probe_started.wait(timeout=2.0))

        # While the single probe is in flight, a second concurrent caller MUST fail fast.
        with self.assertRaises(CircuitOpenError):
            breaker.call(lambda: "second-caller")

        release_probe.set()
        t.join(timeout=2.0)
        self.assertEqual(probe_result, ["probe-ok"])
        self.assertEqual(breaker.state, CircuitState.CLOSED)

    def test_is_failure_predicate_ignores_non_outage_business_errors(self) -> None:
        clock = FakeClock()
        breaker = CircuitBreaker(failure_threshold=1, recovery_timeout=5.0, clock=clock)

        # ValueError treated as a client/validation error, NOT a downstream outage.
        with self.assertRaises(ValueError):
            breaker.call(
                lambda: (_ for _ in ()).throw(ValueError("bad user input")),
                is_failure=lambda exc: not isinstance(exc, ValueError),
            )
        self.assertEqual(breaker.state, CircuitState.CLOSED)


class BulkheadTests(unittest.TestCase):
    def test_caps_concurrent_calls_and_releases_slots_after_error(self) -> None:
        bulkhead = Bulkhead(max_concurrent=2, acquire_timeout=0.0)
        both_inside = threading.Barrier(2)
        release = threading.Event()
        entered = threading.Event()
        entered_count = 0
        count_lock = threading.Lock()

        def hold_slot() -> str:
            nonlocal entered_count
            with count_lock:
                entered_count += 1
                if entered_count == 2:
                    entered.set()
            both_inside.wait(timeout=2.0)
            release.wait(timeout=2.0)
            return "done"

        results: list[str] = []
        threads = [
            threading.Thread(target=lambda: results.append(bulkhead.call(hold_slot)))
            for _ in range(2)
        ]
        for t in threads:
            t.start()

        # Wait until both bulkhead slots are occupied.
        self.assertTrue(entered.wait(timeout=2.0))
        self.assertEqual(bulkhead.snapshot()["active"], 2)
        self.assertEqual(bulkhead.snapshot()["available"], 0)

        # A 3rd concurrent caller must fail fast with BulkheadFullError.
        with self.assertRaises(BulkheadFullError):
            bulkhead.call(lambda: "overflow")

        release.set()
        for t in threads:
            t.join(timeout=2.0)

        self.assertEqual(results, ["done", "done"])
        self.assertEqual(bulkhead.snapshot()["active"], 0)
        self.assertEqual(bulkhead.snapshot()["total_rejected"], 1)

        # Verify an exception inside the bulkhead NEVER leaks its slot.
        with self.assertRaises(RuntimeError):
            bulkhead.call(lambda: (_ for _ in ()).throw(RuntimeError("crash")))
        self.assertEqual(bulkhead.snapshot()["available"], 2)


class IdempotencyStoreTests(unittest.TestCase):
    def test_replays_completed_result_and_expires_after_ttl(self) -> None:
        clock = FakeClock()
        store = IdempotencyStore(ttl_seconds=10.0, clock=clock)
        calls = 0

        def charge_card() -> dict[str, int]:
            nonlocal calls
            calls += 1
            return {"charge_id": calls, "amount": 50}

        first = store.execute("order-1", charge_card, payload={"amount": 50})
        second = store.execute("order-1", charge_card, payload={"amount": 50})

        self.assertFalse(first.replayed)
        self.assertTrue(second.replayed)
        self.assertEqual(first.value, second.value)
        self.assertEqual(calls, 1)  # Downstream was executed ONLY ONCE!

        # After TTL expires, the same key runs fresh again.
        clock.advance(10.0)
        third = store.execute("order-1", charge_card, payload={"amount": 50})
        self.assertFalse(third.replayed)
        self.assertEqual(calls, 2)

    def test_detects_payload_mismatch_conflict(self) -> None:
        store = IdempotencyStore(ttl_seconds=30.0, clock=FakeClock())
        store.execute("order-42", lambda: "charged-50", payload={"amount": 50})

        # Reusing the same key for a DIFFERENT payload must raise a conflict error.
        with self.assertRaises(IdempotencyConflictError):
            store.execute("order-42", lambda: "charged-99", payload={"amount": 99})

    def test_blocks_concurrent_duplicate_and_clears_claim_on_failure(self) -> None:
        store = IdempotencyStore(ttl_seconds=30.0, clock=FakeClock())
        started = threading.Event()
        release = threading.Event()

        def slow_write() -> str:
            started.set()
            release.wait(timeout=2.0)
            return "committed"

        out: list[str] = []
        t = threading.Thread(
            target=lambda: out.append(store.execute("k-race", slow_write, payload=1).value)
        )
        t.start()
        self.assertTrue(started.wait(timeout=2.0))

        # A simultaneous duplicate with the exact same key gets IdempotencyInFlightError.
        with self.assertRaises(IdempotencyInFlightError):
            store.execute("k-race", lambda: "dup", payload=1)

        release.set()
        t.join(timeout=2.0)
        self.assertEqual(out, ["committed"])

        # If an operation fails, its IN_PROGRESS claim must be released so a retry succeeds.
        with self.assertRaises(RuntimeError):
            store.execute(
                "k-retry",
                lambda: (_ for _ in ()).throw(RuntimeError("transient failure")),
                payload=2,
            )
        recovered = store.execute("k-retry", lambda: "succeeded-on-retry", payload=2)
        self.assertEqual(recovered.value, "succeeded-on-retry")
        self.assertFalse(recovered.replayed)


class ResiliencePipelineTests(unittest.TestCase):
    def test_pipeline_ordering_replays_cached_key_even_when_circuit_is_open(self) -> None:
        """Proves WHY Idempotency wraps OUTSIDE the Circuit Breaker."""
        clock = FakeClock()
        pipeline = ResiliencePipeline(
            circuit_breaker=CircuitBreaker(failure_threshold=1, recovery_timeout=10.0, clock=clock),
            bulkhead=Bulkhead(max_concurrent=1),
            idempotency_store=IdempotencyStore(ttl_seconds=60.0, clock=clock),
            clock=clock,
        )

        # 1. Succeed once and cache under 'pay-1'.
        res1 = pipeline.execute(lambda: "receipt-1", idempotency_key="pay-1", payload={"amt": 10})
        self.assertEqual(res1, "receipt-1")

        # 2. Trip the circuit breaker to OPEN with a downstream outage on another key.
        with self.assertRaises(RuntimeError):
            pipeline.execute(
                lambda: (_ for _ in ()).throw(RuntimeError("503")),
                idempotency_key="pay-2",
            )
        self.assertEqual(pipeline.circuit_breaker.state, CircuitState.OPEN)

        # 3. Retrying 'pay-1' STILL succeeds from the Idempotency cache without hitting
        #    the OPEN circuit breaker!
        res_replay = pipeline.execute(
            lambda: "should-never-execute",
            idempotency_key="pay-1",
            payload={"amt": 10},
        )
        self.assertEqual(res_replay, "receipt-1")

        # 4. A brand-new key 'pay-3' fails fast at Circuit Breaker without touching Bulkhead.
        before_bulkhead_accepted = pipeline.bulkhead.snapshot()["total_accepted"]
        with self.assertRaises(CircuitOpenError):
            pipeline.execute(lambda: "blocked", idempotency_key="pay-3")
        self.assertEqual(pipeline.bulkhead.snapshot()["total_accepted"], before_bulkhead_accepted)

    def test_local_bulkhead_rejection_does_not_trip_circuit_breaker(self) -> None:
        """Proves local load shedding does not falsely blame the downstream service."""
        clock = FakeClock()
        pipeline = ResiliencePipeline(
            circuit_breaker=CircuitBreaker(failure_threshold=1, recovery_timeout=10.0, clock=clock),
            bulkhead=Bulkhead(max_concurrent=1),
            idempotency_store=IdempotencyStore(ttl_seconds=60.0, clock=clock),
            clock=clock,
        )
        entered = threading.Event()
        release = threading.Event()

        def slow_downstream() -> str:
            entered.set()
            release.wait(timeout=2.0)
            return "slow-ok"

        t = threading.Thread(
            target=lambda: pipeline.execute(slow_downstream, idempotency_key="slow-1")
        )
        t.start()
        self.assertTrue(entered.wait(timeout=2.0))

        # Second concurrent call hits BulkheadFullError, NOT CircuitOpenError.
        with self.assertRaises(BulkheadFullError):
            pipeline.execute(lambda: "second", idempotency_key="slow-2")

        # Circuit breaker MUST remain CLOSED because the downstream didn't fail!
        self.assertEqual(pipeline.circuit_breaker.state, CircuitState.CLOSED)

        release.set()
        t.join(timeout=2.0)


if __name__ == "__main__":
    unittest.main()
