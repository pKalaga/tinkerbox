"""Deterministic unit tests for TokenBucket."""

from __future__ import annotations

import sys
import threading
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from rate_limiter import TokenBucket


class FakeClock:
    def __init__(self, start: float = 100.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class TokenBucketTests(unittest.TestCase):
    def test_allows_burst_up_to_capacity_then_denies(self) -> None:
        clock = FakeClock()
        bucket = TokenBucket(capacity=3, refill_rate=1.0, clock=clock)

        self.assertTrue(bucket.allow())
        self.assertTrue(bucket.allow())
        self.assertTrue(bucket.allow())
        self.assertFalse(bucket.allow())
        self.assertAlmostEqual(bucket.time_until_available(), 1.0)

    def test_refills_proportionally_and_caps_at_capacity(self) -> None:
        clock = FakeClock()
        bucket = TokenBucket(capacity=4, refill_rate=2.0, initial_tokens=0, clock=clock)

        self.assertFalse(bucket.allow())
        clock.advance(0.5)
        self.assertTrue(bucket.allow())
        self.assertFalse(bucket.allow())

        clock.advance(10.0)
        self.assertAlmostEqual(bucket.available_tokens, 4.0)

    def test_multi_token_cost_and_oversized_request(self) -> None:
        clock = FakeClock()
        bucket = TokenBucket(capacity=5, refill_rate=2.5, clock=clock)

        self.assertTrue(bucket.allow(3))
        self.assertFalse(bucket.allow(3))
        self.assertAlmostEqual(bucket.time_until_available(3), 0.4)
        self.assertFalse(bucket.allow(6))

    def test_validates_configuration_and_inputs(self) -> None:
        with self.assertRaises(ValueError):
            TokenBucket(capacity=0, refill_rate=1.0)
        with self.assertRaises(ValueError):
            TokenBucket(capacity=1, refill_rate=-2.0)
        with self.assertRaises(ValueError):
            TokenBucket(capacity=2, refill_rate=1.0, initial_tokens=3.0)

        bucket = TokenBucket(capacity=2, refill_rate=1.0, clock=FakeClock())
        with self.assertRaises(ValueError):
            bucket.allow(0)
        with self.assertRaises(ValueError):
            bucket.time_until_available(3)

    def test_thread_safety_under_concurrent_burst(self) -> None:
        clock = FakeClock()
        bucket = TokenBucket(capacity=25, refill_rate=1.0, clock=clock)
        barrier = threading.Barrier(8)
        results: list[bool] = []
        results_lock = threading.Lock()

        def worker() -> None:
            barrier.wait()
            local = [bucket.allow() for _ in range(10)]
            with results_lock:
                results.extend(local)

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        self.assertEqual(sum(results), 25)


if __name__ == "__main__":
    unittest.main()
