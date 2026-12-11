---
title: Composable Resilience Kit (Circuit Breaker + Bulkhead + Idempotency)
category: architecture
language: Python + Go + HTML
date: 2026-12-11
summary: Heavily commented Python & Go implementations of Circuit Breaker, Bulkhead, and Idempotency Store with deterministic fault-injection tests and a shared interactive visual HTML lab.
tags: [architecture, resilience, circuit-breaker, bulkhead, idempotency, python, go, html-demo]
---

# Composable Resilience Kit

A single slow downstream service can take down a healthy caller in seconds.
Slow responses block worker threads, timeouts trigger retry storms, and retries on ambiguous failures duplicate side effects.

This kit prevents all three failures by composing **Idempotency Store**, **Circuit Breaker**, and **Bulkhead** in one pipeline.
You get heavily commented Python and Go implementations with zero external dependencies.
The kit also includes deterministic fault-injection tests and an interactive browser lab (`demo.html`).

## The problem this kit solves

Distributed services rarely fail cleanly.
A latency spike in one downstream service triggers three compounding failures on the caller:

- **Worker thread starvation:** Little's Law states `L = λ · W`. If downstream latency (`W`) rises 100x from `50ms` to `5s`, in-flight calls (`L`) rise 100x at the same arrival rate (`λ`). One slow downstream service exhausts every worker thread.
- **Retry amplification:** If four service hops each retry three times on timeout, one user request generates up to `3^4 = 81` downstream attempts. That flood crushes a downstream service trying to recover.
- **Duplicate side effects:** If a timeout happens after a downstream write commits, the caller cannot confirm the outcome. Retrying without an idempotency key duplicates charges, emails, or state mutations.

## Where this kit applies and its limits

Apply these primitives to **outbound calls** toward any downstream service whose latency or availability you do not control.

### High-value scenarios

| Scenario | Primary failure risk | How this kit protects the caller |
| :--- | :--- | :--- |
| **Payment, billing, or order APIs** | Network timeout causes duplicate charge on retry | **Idempotency Store** replays the cached receipt for identical keys and rejects payload mismatches (`422`). |
| **Third-party email or hosted APIs** | Vendor latency spike blocks every worker thread | **Bulkhead** caps concurrent calls to that downstream service so unrelated endpoints stay responsive. |
| **Internal Remote Procedure Call (RPC) fan-out** | One unhealthy downstream service cascades across callers | **Circuit Breaker** trips to `OPEN` and fails fast instead of piling up timeouts. |
| **Post-outage service restarts** | Thousands of callers probe a restarting host at once | **Circuit Breaker** caps `HALF_OPEN` trial probes (pair with jittered cooldowns across hosts). |

### Explicit boundaries and production upgrades

This kit runs **in-process** with zero external dependencies so you can read every line.
Before deploying these patterns to a multi-node cluster, add four production controls:

- **Shared Idempotency Store:** Use a durable store such as PostgreSQL unique keys or Redis `SET NX`. Retries that land on another host then see the same key.
- **Jittered `HALF_OPEN` cooldowns:** Add random jitter to each host's cooldown timer. Jitter stops 500 pods from probing a recovering downstream service at the exact same millisecond.
- **Retry budgets:** Cap client retries globally (for example, `<= 10%` of total traffic) instead of retrying every request a fixed number of times.
- **Server-side protection:** Pair client-side resilience with load-balancer slow-start and server admission control. A client-side Bulkhead protects the caller, not an exposed server under external abuse.

## Case study: why big outages spiral (Nov 12–13, 2026 Outlook outage lens)

Major cloud outages—such as the November 12–13, 2026 Microsoft Outlook / Exchange Online disruption—often outlast the original bug.
They persist because accumulated retry traffic traps the system in a **metastable failure loop**.

### Four stages of a metastable failure loop

1. **Trigger:** A configuration change, routing error, or Transport Layer Security (TLS) handshake glitch pushes latency from `50ms` to `15s`.
2. **Queue saturation:** Under Little's Law (`L = λ · W`), worker threads, sockets, and connection pools fill on both callers and servers.
3. **Domino collapse:** Callers time out and retry, multiplying traffic 3x–10x. Health checks fail on overloaded hosts, so load balancers remove them and push extra load onto survivors.
4. **Recovery stampede:** Engineers roll back the fault and restart servers. Waiting callers immediately flood cold caches, pushing latency back to `15s` and restarting the loop.

### Defense-in-depth placement

No single primitive stops a metastable outage alone.
Each layer in a defense-in-depth architecture breaks one link in the loop:

| Outage stage | Link to break | Layer responsible | Role of this kit |
| :--- | :--- | :--- | :--- |
| **Queue saturation** | Stop one slow downstream service from starving all worker threads | **Client Bulkhead** | Built in (`Bulkhead` caps in-flight slots per downstream service). |
| **Retry storm** | Cut caller arrival rate (`λ -> 0`) once failures cross a threshold | **Client Circuit Breaker + Retry Budget** | Built in (`CircuitBreaker` fails fast in `OPEN` state). |
| **Ambiguous retries** | Prevent duplicate writes when calls time out | **Idempotency Store + Outbox** | Built in (`IdempotencyStore` caches receipts and rejects payload drift). |
| **Recovery stampede** | Ramp traffic gradually to restarted hosts | **Jittered `HALF_OPEN` + Server Slow-Start** | Probe cap built in (`half_open_max_calls`); pair with jitter and load-balancer slow-start in production. |

## Why pipeline ordering matters

Each primitive handles a distinct failure mode, so **always keep the wrapping order intact**.
Wrap `IdempotencyStore` outermost, `CircuitBreaker` in the middle, and `Bulkhead` closest to the downstream service:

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

- **Idempotency Store before Circuit Breaker:** If a prior request cached its receipt, a retry returns `200 OK` from cache even while the Circuit Breaker is `OPEN`.
- **Circuit Breaker before Bulkhead:** If the Circuit Breaker is `OPEN`, it rejects calls immediately without occupying a Bulkhead slot.
- **Bulkhead closest to downstream service:** Only calls that pass deduplication and health checks occupy a worker thread slot.

### Production invariants implemented in code

- **Monotonic clock (`time.monotonic` / Go `time.Now().Sub`):** Cooldowns and Time-To-Live (TTL) windows never freeze when Network Time Protocol (NTP) adjusts wall time.
- **No `HALF_OPEN` thundering herd:** Both implementations track in-flight trial probes (`_half_open_in_flight` / `halfOpenInFlight`). Only `half_open_max_calls` probes pass when cooldown expires.
- **Local load shedding stays separate from downstream crashes:** The `is_failure` (`IsFailure` in Go) hook excludes `BulkheadFullError` from Circuit Breaker failure counts. Local saturation does not misclassify a healthy downstream service as dead.
- **Safe retry cleanup and payload fingerprinting:** Failed calls delete their `IN_PROGRESS` claim so retries can recover. Reusing an idempotency key with a different payload raises `IdempotencyConflictError`.

## Visual architecture and outage diagrams

These four diagrams show the request pipeline, Circuit Breaker state machine, metastable outage loop, and replay sequence.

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

The Circuit Breaker transitions between `CLOSED`, `OPEN`, and `HALF_OPEN`, capping concurrent trial probes during recovery.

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

This loop shows how a single latency spike escalates into a recovery stampede and which layer breaks each link.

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

This sequence proves that retrying a committed key returns a cached `200 OK` even after the Circuit Breaker trips to `OPEN`.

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

Run `demo.html` standalone in your browser or connect it to the live Python or Go server.
If a backend listens on port `8765`, `demo.html` detects it automatically and routes every request there.

### Option A: Zero-setup browser mode

Open `demo.html` directly from your file manager or terminal:

```bash
xdg-open snippets/architecture/resilience-kit/demo.html
```

Standalone mode runs an identical JavaScript implementation inside the page.

### Option B: Live Python engine

Prerequisites: Python 3.12+.

1. Start the Python demo server:
   ```bash
   cd snippets/architecture/resilience-kit
   python3 demo_server.py
   ```
2. Open `http://127.0.0.1:8765` in your browser and confirm the top badge shows **Live Python Engine**.

### Option C: Live Go engine

Prerequisites: Go 1.24+.

1. Start the Go demo server:
   ```bash
   cd snippets/architecture/resilience-kit/go
   go run ./cmd/demo
   ```
2. Open `http://127.0.0.1:8765` in your browser and confirm the top badge shows **Live Go Engine**.

### Guided one-click scenarios

Click any of the four scenario buttons in `demo.html` to test an invariant:

- **Trip & Recover Circuit:** Drives `CLOSED -> OPEN -> HALF_OPEN -> CLOSED`.
- **Saturate Bulkhead:** Sends 5 concurrent slow calls; 2 acquire slots and 3 shed load without tripping the Circuit Breaker.
- **Safe Retry & Payload Conflict:** Replays a cached `$50` receipt, then rejects a `$99` payload under the same key.
- **Replay While Circuit Is OPEN:** Proves why `IdempotencyStore` wraps outside `CircuitBreaker`.

## Run tests and CLI walkthrough

Both test suites use fake clocks and thread barriers so every test finishes in milliseconds without real sleeps.

### Python

Prerequisites: Python 3.12+.

1. Run the 10 unit and concurrency tests:
   ```bash
   cd snippets/architecture/resilience-kit
   python3 -m unittest test_resilience.py -v
   ```
   Expected result: `Ran 10 tests` with `OK`.
2. Run the Command-Line Interface (CLI) walkthrough:
   ```bash
   python3 resilience.py
   ```

### Go

Prerequisites: Go 1.24+ (and optional `golangci-lint`).

1. Run static checks and the 10 Go unit and goroutine tests:
   ```bash
   cd snippets/architecture/resilience-kit/go
   go vet ./...
   go test -v ./...
   ```
   Expected result: all 10 `Test*` functions report `PASS`.
2. Run the optional linter:
   ```bash
   golangci-lint run ./...
   ```

## Python vs. Go idioms

Both implementations enforce the same invariants using each language's native concurrency primitives.

| Concept | Python (`resilience.py`) | Go (`go/resilience.go`) |
| :--- | :--- | :--- |
| Monotonic clock | Explicit `time.monotonic` | Built into `time.Now()` (`now.Sub(t)`) |
| Bulkhead semaphore | `threading.BoundedSemaphore` + `try/finally` | Buffered `chan struct{}` + `select` + `defer` |
| Cancellation | Optional `acquire_timeout` | Native `context.Context` + `time.NewTimer` |
| Error branching | Custom exception hierarchy | Sentinel + typed errors (`errors.Is` / `errors.As`) |
| Type safety | `Generic[T]` | Go generics (`Execute[T any]`, `DoIdempotent[T any]`) |

## Key learnings

Building both implementations and mapping them to real outages highlights six core lessons:

- **Order determines correctness:** Wrapping `IdempotencyStore` outside `CircuitBreaker` keeps safe retries succeeding during an outage. Wrapping `CircuitBreaker` outside `Bulkhead` prevents known failures from consuming worker slots.
- **Local load shedding is not a downstream outage:** If `BulkheadFullError` increments Circuit Breaker failures, high traffic against a healthy downstream service falsely trips the Circuit Breaker. Exclude local rejections explicitly.
- **Recovery needs its own guardrails:** Without a `HALF_OPEN` probe cap and per-host jitter, waiting callers create a recovery stampede that re-crashes freshly restarted hosts.
- **Clocks and cleanup hide subtle bugs:** Wall clocks jump under NTP, so cooldowns and TTLs require monotonic clocks. Idempotency stores must delete `IN_PROGRESS` claims on failure so callers can safely retry.
- **Test concurrency deterministically:** Injecting a fake clock and synchronization barriers lets you test `OPEN -> HALF_OPEN` transitions and Bulkhead saturation without flaky sleeps.
- **Client primitives are one layer of defense:** Production resilience pairs this kit with shared idempotency storage, retry budgets, fallback/outbox queues, and server-side slow-start.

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
