---
title: Composable Resilience Kit (Circuit Breaker + Bulkhead + Idempotency)
category: architecture
language: Python + Go + HTML
date: 2026-12-11
summary: Heavily commented Python & Go implementations of Circuit Breaker, Bulkhead, and Idempotency Store with deterministic fault-injection tests and a shared interactive visual HTML lab.
tags: [architecture, resilience, circuit-breaker, bulkhead, idempotency, python, go, html-demo]
---

# Composable Resilience Kit

A single slow dependency can take down a healthy service in seconds.
When downstream latency jumps, caller threads block waiting on sockets, timeouts trigger retry storms, and retries on ambiguous failures risk double-charging or duplicating side effects.

This kit solves those three failure modes by composing **Idempotency Store**, **Circuit Breaker**, and **Bulkhead** in a strict pipeline.
You get heavily commented, zero-dependency implementations in Python and Go, deterministic fault-injection tests, and an interactive browser lab (`demo.html`) to watch each failure mode play out live.

## The problem this kit solves

Distributed services rarely fail cleanly.
Instead, a partial slowdown in one dependency triggers three compounding failures on the caller side:

1. **Thread and connection starvation:** By Little's Law (`L = λ · W`), if downstream latency (`W`) increases 100x from `50ms` to `5s`, concurrent in-flight requests (`L`) increase 100x at the same arrival rate (`λ`). One slow API exhausts every worker thread in your service.
2. **Retry amplification:** If four service hops each retry three times on timeout, a single user request generates up to `3^4 = 81` downstream attempts. Those retries crush a dependency that is already struggling to recover.
3. **Duplicate side effects:** When a network timeout occurs after a downstream write succeeds, the caller cannot tell whether the request succeeded or failed. Retrying without an idempotency key duplicates payments, emails, or state mutations.

## Where this kit applies (and where it does not)

Use these primitives on **outbound calls** from your service to any dependency whose latency or availability you do not control.

### High-value scenarios

| Scenario | Primary failure risk | How this kit protects your service |
| :--- | :--- | :--- |
| **Payment, billing, or order APIs** | Network timeout causes duplicate charge on retry | **Idempotency Store** replays the original receipt for identical keys and rejects payload mismatches (`422`). |
| **Third-party SaaS or email APIs** | Vendor latency spike blocks all web workers | **Bulkhead** caps concurrent calls to that vendor so unrelated endpoints stay fast. |
| **Internal RPC fan-out** | One unhealthy downstream service cascades across callers | **Circuit Breaker** trips to `OPEN` and fails fast instead of piling up timeouts. |
| **Post-outage service restarts** | Thousands of clients probe a restarting dependency at once | **Circuit Breaker** limits `HALF_OPEN` trial probes (combine with jittered cooldowns across hosts). |

### Explicit boundaries and production upgrades

This kit runs **in-process** with zero external dependencies so you can read and step through every line.
Before deploying these patterns across a multi-node cluster, add four production companions:

- **Shared idempotency store:** Replace the in-memory dictionary with a durable store (for example, PostgreSQL unique keys or Redis with atomic `SET NX`) so retries hitting a different host see the same key.
- **Jittered `HALF_OPEN` cooldowns:** Add random jitter to each host's cooldown timer so 500 pods do not send recovery probes at the exact same millisecond.
- **Retry budgets:** Cap client retries globally (for example, <= 10% of total requests) instead of applying a fixed retry count per request.
- **Server-side protection:** Combine client-side resilience with load-balancer slow-start and server admission control; a client-side bulkhead protects the *caller*, not an unprotected server under external abuse.

## Case study: why big outages spiral (Nov 12–13, 2026 Outlook outage lens)

Large cloud outages—including the November 12–13, 2026 Microsoft Outlook / Exchange Online disruption—often last hours longer than the initial bug because of a **metastable failure loop**.
Even after engineers deploy a fix, the accumulated traffic load keeps the system stuck in a degraded state.

### Four stages of a metastable failure loop

1. **Trigger:** A configuration change, routing error, or TLS handshake glitch pushes latency from `50ms` to `15s`.
2. **Queue saturation:** Under Little's Law (`L = λ · W`), threads, sockets, and connection pools fill up on both callers and servers.
3. **Domino collapse:** Callers time out and retry, multiplying incoming traffic 3x–10x. Health checks fail on overloaded hosts, so load balancers pull hosts out of rotation and dump their load onto fewer survivors.
4. **Recovery stampede:** Engineers roll back the bad change and restart servers. Waiting clients immediately flood cold caches and fresh pools, pushing latency back to `15s` and restarting the loop.

### Defense-in-depth placement

No single primitive stops a metastable outage on its own.
Each layer in a production defense-in-depth architecture breaks one link in the loop:

| Outage stage | Link to break | Layer responsible | Role of this kit |
| :--- | :--- | :--- | :--- |
| **Queue saturation** | Stop one slow dependency from starving all caller workers | **Client Bulkhead** | Built in (`Bulkhead` caps in-flight slots per dependency). |
| **Retry storm** | Cut caller arrival rate (`λ -> 0`) once dependency fails | **Client Circuit Breaker + Retry Budget** | Built in (`CircuitBreaker` fails fast in `OPEN` state). |
| **Ambiguous retries** | Prevent duplicate side effects when calls time out | **Idempotency Store + Outbox** | Built in (`IdempotencyStore` caches receipts and detects payload drift). |
| **Recovery stampede** | Ramp traffic gradually to newly restarted hosts | **Jittered `HALF_OPEN` + Server Slow-Start** | Probe cap built in (`half_open_max_calls`); pair with jitter and LB slow-start in production. |

## Why pipeline ordering matters

Each primitive handles a different failure mode, and **the wrapping order is non-negotiable**.
Place `IdempotencyStore` outermost, `CircuitBreaker` in the middle, and `Bulkhead` closest to the downstream call:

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

### Why this order works

- **Idempotency before Circuit Breaker:** If a prior request succeeded and cached its receipt, a client retry returns `200 OK` from cache even while the circuit is `OPEN`.
- **Circuit Breaker before Bulkhead:** If the downstream is known to be failing, the breaker rejects immediately without occupying a scarce concurrency slot.
- **Bulkhead closest to downstream:** Only calls that pass deduplication and health checks consume an in-flight worker slot.

### Production invariants implemented in code

- **Monotonic clock (`time.monotonic` / Go `time.Now().Sub`):** Cooldowns and Time-To-Live (TTL) windows never freeze or jump when Network Time Protocol (NTP) adjusts wall-clock time.
- **No `HALF_OPEN` thundering herd:** Both implementations track in-flight trial probes (`_half_open_in_flight` / `halfOpenInFlight`) so only `half_open_max_calls` probes pass when cooldown expires.
- **Local load shedding does not trip the circuit:** `BulkheadFullError` is excluded from Circuit Breaker failure counting via `is_failure` (`IsFailure` in Go) so your own concurrency cap does not misclassify a healthy downstream as dead.
- **Safe retry cleanup and payload fingerprinting:** Failed calls delete their `IN_PROGRESS` idempotency claim so retries can succeed later, while reusing a key with a different payload raises `IdempotencyConflictError`.

## Visual architecture and outage diagrams

These four diagrams map the request path, Circuit Breaker state transitions, metastable outage loop, and end-to-end replay sequence.

### 1. Request pipeline and fallback routing

Every request enters the Idempotency Store first, then passes through the Circuit Breaker and Bulkhead before reaching the downstream service.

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

### 2. Circuit Breaker state machine (anti-thundering-herd probe cap)

The breaker transitions between `CLOSED`, `OPEN`, and `HALF_OPEN`, capping concurrent trial probes during recovery.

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

### 3. Why real outages spiral (metastable failure) and where each layer breaks the loop

This loop shows how a single latency spike escalates into a recovery stampede and which control breaks each link.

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

### 4. Sequence: why Idempotency wraps outside the Circuit Breaker

This sequence proves that retrying an already-committed key returns a cached `200 OK` even after the circuit trips to `OPEN`.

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

## Interactive HTML demo (`demo.html`)

Run the visual learning lab either standalone in your browser or backed by the live Python or Go engine.
When a local backend server runs on port `8765`, `demo.html` detects it automatically and routes every click and 5x burst to the real implementation.

### Option A: Zero-setup browser mode

Open `demo.html` directly from your file manager or terminal:
```bash
xdg-open snippets/architecture/resilience-kit/demo.html
```
Standalone mode runs an identical commented JavaScript mirror inside the page.

### Option B: Live multi-threaded Python engine

Prerequisites: Python 3.12+.

```bash
cd snippets/architecture/resilience-kit
python3 demo_server.py
# Open http://127.0.0.1:8765 in your browser
```

### Option C: Live concurrent Go engine

Prerequisites: Go 1.24+.

```bash
cd snippets/architecture/resilience-kit/go
go run ./cmd/demo
# Open http://127.0.0.1:8765 in your browser
```

### Guided one-click scenarios

Use the four scenario buttons inside `demo.html` to observe each invariant:
1. **Trip & Recover Circuit:** Drives `CLOSED -> OPEN -> HALF_OPEN -> CLOSED`.
2. **Saturate Bulkhead:** Fires 5 concurrent slow calls; 2 acquire slots and 3 shed load fast without tripping the circuit.
3. **Safe Retry & Payload Conflict:** Replays a cached `$50` receipt, then rejects a `$99` payload under the same key.
4. **Replay While Circuit Is OPEN:** Proves why `IdempotencyStore` wraps outside `CircuitBreaker`.

## Run tests and CLI walkthrough

Run the deterministic Python and Go test suites to verify timing, concurrency, and failure invariants without real sleeps.

### Python

Prerequisites: Python 3.12+.

```bash
cd snippets/architecture/resilience-kit
python3 -m unittest test_resilience.py -v
python3 resilience.py
```

### Go

Prerequisites: Go 1.24+ (and optional `golangci-lint`).

```bash
cd snippets/architecture/resilience-kit/go
go vet ./...
go test -v ./...
golangci-lint run ./...
```

## Python vs. Go idioms

Both implementations share identical semantics while using each language's native concurrency primitives.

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
| `test_resilience.py` | 10 deterministic Python unit and concurrency fault-injection tests |
| `go/resilience.go` | Heavily commented Go `CircuitBreaker`, `Bulkhead`, `IdempotencyStore`, and `Pipeline` (stdlib only) |
| `go/resilience_test.go` | 10 deterministic Go unit and goroutine concurrency tests |
| `go/cmd/demo/main.go` | Live Go `net/http` server wiring `demo.html` to `go/resilience.go` |
| `demo.html` | Interactive Tokyo Night visual learning lab (standalone, Python-backed, or Go-backed) |
| `demo_server.py` | Optional Python `ThreadingHTTPServer` wiring `demo.html` to `resilience.py` |
