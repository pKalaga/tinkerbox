---
title: Composable Resilience Kit (Circuit Breaker + Bulkhead + Idempotency)
category: architecture
language: Python + Go + HTML
date: 2026-12-11
summary: Heavily commented Python & Go implementations of Circuit Breaker, Bulkhead, and Idempotency Store with deterministic fault-injection tests and a shared interactive visual HTML lab.
tags: [architecture, resilience, circuit-breaker, bulkhead, idempotency, python, go, html-demo]
---

# Composable Resilience Kit

> Learn three core distributed-systems reliability primitives—**Circuit Breaker**, **Bulkhead**, and **Idempotency Store**—through heavily commented, zero-dependency code and an interactive visual HTML demo.

## Why Pipeline Ordering Matters

Each primitive solves a different failure mode, and **the order they wrap a downstream call is critical**:

```text
Caller
  │
  ▼
[1. Idempotency Store]  ──▶ Cache hit? Return stored receipt immediately
  │                         (even while the Circuit Breaker is OPEN!)
  ▼
[2. Circuit Breaker]    ──▶ Downstream unhealthy? Fail fast BEFORE
  │                         consuming a scarce Bulkhead concurrency slot.
  ▼
[3. Bulkhead]           ──▶ Caps concurrent in-flight calls (max N slots)
  │                         so slow dependencies cannot starve worker threads.
  ▼
Downstream Service
```

### Subtle Production Invariants Explained in Code
- **Monotonic clock (`time.monotonic`):** Cooldowns and TTLs never freeze or skip on NTP wall-clock jumps.
- **No `HALF_OPEN` thundering herd:** Tracks `_half_open_in_flight` so only `half_open_max_calls` trial probes slip through when a cooldown expires.
- **Local load shedding ≠ downstream crash:** `BulkheadFullError` is excluded from Circuit Breaker failure counting via `is_failure` so our own concurrency cap doesn't falsely trip the circuit.
- **Safe retries + payload fingerprint check:** Failed calls release their `IN_PROGRESS` idempotency claim so retries can recover, while reusing a key with a *different* payload raises `IdempotencyConflictError`.

## Interactive HTML Demo (`demo.html`)

Two ways to run the visual learning lab:

### Option A: Zero-setup (open directly in any browser)
Open `demo.html` directly from your file manager or terminal:
```bash
xdg-open snippets/architecture/resilience-kit/demo.html
```
Runs in **Standalone Browser Mode** using an identical commented JS mirror right inside the page.

### Option B: Wired to the Live Multi-Threaded Python Engine
```bash
cd snippets/architecture/resilience-kit
python3 demo_server.py
# Open http://127.0.0.1:8765 in your browser
```

### Option C: Wired to the Live Concurrent Go Engine
```bash
cd snippets/architecture/resilience-kit/go
go run ./cmd/demo
# Open http://127.0.0.1:8765 in your browser
```
`demo.html` auto-detects whichever backend is running (`Live Python Engine` or `Live Go Engine`) and executes every click and 5x burst against the real implementation.

**Try the 4 built-in 1-click scenarios:**
1. **Trip & Recover Circuit** (`CLOSED → OPEN → HALF_OPEN → CLOSED`)
2. **Saturate Bulkhead** (5 concurrent slow calls → 2 enter, 3 shed load fast without tripping the circuit)
3. **Safe Retry & Payload Conflict** (instant replay on `$50`, conflict caught on `$99`)
4. **Replay While Circuit Is OPEN** (proves why Idempotency wraps outside Circuit Breaker)

## Run Tests & CLI Walkthrough

### Python
```bash
cd snippets/architecture/resilience-kit
python3 -m unittest test_resilience.py -v
python3 resilience.py
```

### Go
```bash
cd snippets/architecture/resilience-kit/go
go vet ./...
go test -v ./...
golangci-lint run ./...
```

## Python vs. Go Idioms Compared

| Concept | Python (`resilience.py`) | Go (`go/resilience.go`) |
| :--- | :--- | :--- |
| Monotonic clock | Explicit `time.monotonic` | Built into `time.Now()` (`now.Sub(t)`) |
| Bulkhead semaphore | `threading.BoundedSemaphore` + `try/finally` | Buffered `chan struct{}` + `select` + `defer` |
| Cancellation | Optional `acquire_timeout` | Native `context.Context` + `time.NewTimer` |
| Error branching | Custom exception hierarchy | Sentinel + typed errors (`errors.Is` / `errors.As`) |
| Type safety | `Generic[T]` | Go generics (`Execute[T any]`, `DoIdempotent[T any]`) |

## Files

| File | Purpose |
| :--- | :--- |
| `resilience.py` | Heavily commented Python `CircuitBreaker`, `Bulkhead`, `IdempotencyStore`, and `ResiliencePipeline` (stdlib only) |
| `test_resilience.py` | 10 deterministic Python unit & concurrency fault-injection tests |
| `go/resilience.go` | Heavily commented Go `CircuitBreaker`, `Bulkhead`, `IdempotencyStore`, and `Pipeline` (stdlib only) |
| `go/resilience_test.go` | 10 deterministic Go unit & goroutine concurrency tests |
| `go/cmd/demo/main.go` | Live Go `net/http` server wiring `demo.html` to `go/resilience.go` |
| `demo.html` | Interactive Tokyo Night visual learning lab (standalone, Python-backed, or Go-backed) |
| `demo_server.py` | Optional Python `ThreadingHTTPServer` wiring `demo.html` to `resilience.py` |
