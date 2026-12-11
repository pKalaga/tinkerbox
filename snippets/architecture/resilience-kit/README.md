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

## Visual Architecture & Outage Recovery Diagrams

### 1. Request Pipeline & Fallback Routing
```mermaid
flowchart TD
    Req["Incoming Request<br/>(Idempotency-Key + Payload)"] --> Idem{"1. Idempotency Store<br/>Key already seen?"}

    Idem -- "COMPLETED + same hash" --> Replay["Return Cached Receipt<br/>(even while Circuit is OPEN!)"]
    Idem -- "COMPLETED + diff hash" --> Conflict["422 IdempotencyConflictError"]
    Idem -- "IN_PROGRESS" --> InFlight["409 IdempotencyInFlightError"]

    Idem -- "New key (claim IN_PROGRESS)" --> CB{"2. Circuit Breaker<br/>State?"}
    CB -- "OPEN or probe budget full" --> FailFast["503 CircuitOpenError<br/>(release key + route to Fallback/Outbox)"]
    CB -- "CLOSED or HALF_OPEN probe" --> BH{"3. Bulkhead<br/>Free slot available?"}

    BH -- "All slots busy" --> Shed["429 BulkheadFullError<br/>(local load-shedding — does NOT trip CB)"]
    BH -- "Slot acquired" --> DS["Downstream Service<br/>(e.g. Payment / Email API)"]

    DS -- "Success" --> Commit["Commit COMPLETED + TTL<br/>Release slot & reset CB streak"]
    DS -- "Failure / Timeout" --> Unwind["Delete IN_PROGRESS claim<br/>Release slot & increment CB failures"]
```

### 2. Circuit Breaker State Machine (With Anti-Thundering-Herd Probe Cap)
```mermaid
stateDiagram-v2
    [*] --> CLOSED
    CLOSED --> CLOSED: Success (reset failure streak)
    CLOSED --> OPEN: Consecutive failures >= threshold
    OPEN --> OPEN: Reject fast (CircuitOpenError + Retry-After)
    OPEN --> HALF_OPEN: Monotonic cooldown elapsed (+ jitter at scale)
    HALF_OPEN --> HALF_OPEN: Extra callers rejected while probe in flight
    HALF_OPEN --> CLOSED: Trial probe(s) succeed
    HALF_OPEN --> OPEN: Any trial probe fails (restart cooldown)
```

### 3. Why Real Outages Spiral (*Metastable Failure*) & Where Each Layer Breaks the Loop
```mermaid
flowchart LR
    A["Config / TLS Glitch<br/>Latency 50ms -> 15s"] --> B["Queues & Sockets Fill<br/>(Little's Law: L = λ · W)"]
    B --> C["Client Timeouts & Retries<br/>Traffic Multiplies 3x–10x"]
    C --> D["Health Checks Fail<br/>LB Drops Hosts -> Domino Load"]
    D --> E["Fix Deployed -> Servers Restart<br/>Recovery Stampede Crushes Them"]
    E --> B

    BHFix["BULKHEAD<br/>Caps in-flight L per dependency"] -. breaks .-> B
    CBFix["CIRCUIT BREAKER + JITTER<br/>Cuts λ -> 0 & staggers HALF_OPEN probes"] -. breaks .-> C
    SlowStart["SERVER SLOW-START<br/>Ramps traffic gradually to rebooted hosts"] -. breaks .-> E
```

### 4. Sequence: Why Idempotency Wraps *Outside* the Circuit Breaker
```mermaid
sequenceDiagram
    actor Client
    participant Idem as 1. Idempotency Store
    participant CB as 2. Circuit Breaker
    participant BH as 3. Bulkhead
    participant DS as Downstream

    Note over Client,DS: Step 1 — Initial payment succeeds and caches receipt
    Client->>Idem: POST /pay (key=pay-1, $50)
    Idem->>CB: claim IN_PROGRESS
    CB->>BH: CLOSED -> allow
    BH->>DS: slot 1/2 acquired
    DS-->>BH: 200 OK (TX-0001)
    BH-->>Idem: release slot
    Idem-->>Client: 200 OK (TX-0001, cached 30s)

    Note over CB,DS: Step 2 — Downstream outage trips Circuit Breaker to OPEN

    Note over Client,DS: Step 3 — Client retries pay-1 (ambiguous network timeout)
    Client->>Idem: POST /pay (key=pay-1, $50)
    Idem-->>Client: 200 OK (TX-0001, REPLAYED!) — never touched OPEN circuit!

    Note over Client,DS: Step 4 — Brand-new payment pay-2 arrives while OPEN
    Client->>Idem: POST /pay (key=pay-2, $50)
    Idem->>CB: claim IN_PROGRESS
    CB-->>Idem: CircuitOpenError (fail fast, Bulkhead untouched!)
    Idem-->>Client: 503 CircuitOpenError (IN_PROGRESS claim cleaned up)
```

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
