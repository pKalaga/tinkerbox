---
title: Token Bucket Rate Limiter
category: systems
language: Python
date: 2026-12-11
summary: Thread-safe monotonic-clock token bucket with burst control, retry-after calculation, and injectable clock for deterministic tests.
tags: [systems, rate-limiting, concurrency, python]
---

# Token Bucket Rate Limiter

> Thread-safe monotonic-clock token bucket with burst control, retry-after calculation, and injectable clock for deterministic tests.

## Why / Problem

API gateways, webhook workers, and CLI clients need predictable throughput caps that tolerate short bursts without hammering downstream services. Naive `time.time()` implementations break on wall-clock jumps (NTP adjustments), and sleeping in tests makes suites slow and flaky.

## Approach

- **Lazy refill:** Tokens accumulate based on elapsed `time.monotonic()` time since the last check—no background timer threads required.
- **Bounded burst:** Available tokens are capped at `capacity` to prevent unbounded credit hoarding during idle periods.
- **Actionable rejection:** `time_until_available(tokens)` computes the exact wait duration so callers can emit `Retry-After` headers or schedule backoff.
- **Deterministic testing:** Accepting an injectable `clock` callable eliminates `time.sleep()` from unit tests.

## Run & Test

```bash
cd snippets/systems/token-bucket-rate-limiter
python3 -m unittest test_rate_limiter.py -v
python3 rate_limiter.py
```

## Key Takeaways

- Always measure elapsed intervals with `time.monotonic()`, never wall-clock `time.time()`.
- Keeping refill state guarded by a single lock makes the limiter safe across worker threads with negligible contention.
