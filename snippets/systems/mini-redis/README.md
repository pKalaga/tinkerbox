---
title: Mini-Redis KV Store (TTL + WAL Crash Recovery)
category: systems
language: Go + Python + HTML
date: 2026-12-11
summary: Zero-dependency Go and Python Redis-style KV store with a single-writer actor loop, CRC32 binary WAL, torn-tail crash recovery, hybrid TTL expiration, atomic log compaction, RESP2 TCP server, and interactive HTML lab.
---

# Mini-Redis KV Store (TTL + WAL Crash Recovery)

Plain in-memory hash maps lose every key on `SIGKILL`, leak memory when expired keys stay unread, and corrupt data under partial disk writes.
This snippet implements a zero-dependency Key-Value (KV) store in **Go 1.24** and **Python 3.12**.
A shared interactive HTML lab lets you inspect binary Write-Ahead Log (WAL) frames and trigger crashes live.

Both engines read and write the **exact same binary WAL format**, so a log written by Go recovers cleanly in Python and vice versa.

## Problem statement

Naive caches break in four predictable ways under production failures:

- **Volatile state loss:** A crash or out-of-memory kill wipes RAM unless mutations reach durable storage first.
- **Torn writes and silent bit-rot:** Power loss mid-write leaves half-written records at the file tail, while disk corruption corrupts bytes in the middle.
- **Resurrected expired keys:** Logging relative Time-To-Live (TTL) durations causes dead keys to come back to life if a node restarts after downtime.
- **Unbounded log growth:** Append-only logs grow forever unless an online compaction process rewrites live keys atomically.

## Architecture overview

The engine routes every client command through one single-writer actor loop. This Redis-style design removes hot-path lock contention and keeps in-memory state strictly ordered with WAL appends.

```mermaid
flowchart TB
    subgraph Clients["Client Surfaces"]
        CLI["redis-cli / TCP (RESP2)"]
        LIB["Go / Python Library API"]
        UI["demo.html (HTTP Bridge)"]
    end

    subgraph Actor["Single-Writer Actor Loop (Zero Hot-Path Locks)"]
        Q["Bounded Command Channel / Queue"]
        LOOP["Actor Loop: execute() + activeTTL + everysec fsync"]
        MEM["In-Memory Map + Expiring Key Set"]
    end

    subgraph Storage["Durable Storage (POSIX Filesystem)"]
        WAL["wal.log (CRC32 Binary Frames)"]
        TMP["wal.log.compact.tmp -> fsync -> rename -> dir fsync"]
    end

    CLI --> Q
    LIB --> Q
    UI --> Q
    Q --> LOOP
    LOOP -->|"1. Write-Ahead Append"| WAL
    LOOP -->|"2. Apply in RAM"| MEM
    LOOP -->|"3. Two-Phase Compact"| TMP
    TMP -.->|"Atomic Swap"| WAL
```

### Shared binary WAL wire format

Every `wal.log` starts with an 8-byte header (`MREDWAL\x01`). Each subsequent mutation is a big-endian, Cyclic Redundancy Check (CRC32) framed record:

| Offset | Size | Field | Purpose |
| :--- | :--- | :--- | :--- |
| `0` | `4 B` | `FrameLen` (`uint32`) | Byte length of `CRC32 + Body` (capped at 64 MiB). |
| `4` | `4 B` | `CRC32` (`uint32`) | IEEE CRC32 checksum computed over `Body`. |
| `8` | `1 B` | `Op` (`uint8`) | `1 = SET`, `2 = DEL`, `3 = EXPIRE`, `4 = FLUSH`. |
| `9` | `8 B` | `ExpireAtMs` (`int64`) | `0` for persistent keys; absolute Unix epoch milliseconds for TTL keys. |
| `17` | `4 B` | `KeyLen` (`uint32`) | Byte length of `Key`. |
| `21` | `4 B` | `ValLen` (`uint32`) | Byte length of `Value`. |
| `25` | `KeyLen + ValLen` | `Key`, `Value` | Binary-safe UTF-8 key and arbitrary byte value (preserves `\r\n` and `\x00`). |

## Key design choices and trade-offs

| Mechanism | Chosen design | Trade-off |
| :--- | :--- | :--- |
| **Concurrency** | Single-writer actor goroutine (Go) / thread (Python). | Zero lock contention and strict linearizability; single-core ceiling for CPU-bound writes. |
| **Write ordering** | Append to WAL **before** mutating RAM. | Disk errors (`ENOSPC`) never leave phantom keys in memory. |
| **TTL persistence** | Store absolute `ExpireAtMs` Unix milliseconds in WAL. | Replay skips keys that expired during downtime; depends on synchronized host clocks. |
| **Active TTL sweep** | Redis bounded random sampling (20 keys/round, stop if <=25% expired, max 4 rounds). | Keeps `SET`/`DEL` O(1) and caps event-loop pause time; stale keys may wait briefly before eviction. |
| **Corruption policy** | Truncate an incomplete or bad-CRC **tail** frame; fail fast with `ErrCorruptWAL` on **mid-log** corruption. | Recovers cleanly from `SIGKILL` torn writes without hiding disk bit-rot. |
| **WAL compaction** | Two-phase online rewrite: snapshot live keys -> write `.tmp` off-actor -> drain concurrent delta -> `fsync(.tmp)` -> `rename` -> `fsync(dir)`. | Keeps reads and writes live during disk I/O; temporarily uses 2x disk space during swap. |

## Critical-path call graphs

### Write and crash-recovery flow

The sequence diagram traces a Redis Serialization Protocol v2 (RESP2) `SET` call through the actor loop and shows how startup recovery repairs a trailing torn write.

```mermaid
sequenceDiagram
    participant C as TCP Client (redis-cli)
    participant S as Server.handleConn
    participant A as Engine Actor (run)
    participant W as WAL (wal.log)

    C->>S: RESP2 SET key val EX 30
    S->>A: Submit cmdSet(key, val, ttl=30s)
    A->>W: WAL.Append(OpSet, nowMs+30000, key, val)
    Note over W: Encode [Len | CRC32 | Body], write, fsync(policy)
    W-->>A: nil
    A->>A: Update data[key] and expiring[key]
    A-->>S: reply OK
    S-->>C: +OK\r\n

    Note over A,W: On SIGKILL and restart, call OpenWAL()
    A->>W: Verify header MREDWAL\x01 and scan CRC32 frames
    alt Trailing incomplete or bad-CRC frame
        W->>W: Truncate to last valid offset and fsync
    else Mid-log bad CRC (bytes follow)
        W-->>A: Return ErrCorruptWAL (fail fast)
    end
```

### Two-phase online atomic compaction

Online compaction moves snapshot disk writes off the actor goroutine while capturing concurrent writes in `compactDelta`.

```mermaid
sequenceDiagram
    participant Caller as Engine.Compact()
    participant Engine as Actor Goroutine
    participant Disk as POSIX Filesystem

    Caller->>Engine: Phase 1 - cmdCompactStart
    Engine->>Engine: Copy live non-expired keys and set compacting = true
    Engine-->>Caller: snapshot []Record

    Note over Engine: Actor continues serving SET and GET (buffering writes in compactDelta)
    Caller->>Disk: Phase 2 - Write wal.log.compact.tmp and fsync(tmp)

    Caller->>Engine: Phase 3 - cmdCompactFinish(tmpFile)
    Engine->>Disk: Append compactDelta, fsync(tmp), and close
    Engine->>Disk: os.Rename(tmp, wal.log) and fsync(parentDir)
    Engine->>Engine: Reopen wal.log and set compacting = false
    Engine-->>Caller: CompactResult(oldBytes, newBytes)
```

## Measured Go benchmarks

Measured on an 11th Gen Intel Core i7-1185G7 (`go test -bench=. -benchmem -benchtime=400ms .`):

| Benchmark | Latency (`ns/op`) | Throughput (approx.) | Memory (`B/op`) | What it proves |
| :--- | ---: | ---: | ---: | :--- |
| `BenchmarkGet` | `774 ns` | ~1.29M ops/s | `416 B` | Lock-free actor read path stays sub-microsecond. |
| `BenchmarkSetFsyncNo` | `1,817 ns` | ~550k ops/s | `526 B` | OS page-cache append speed without disk flush. |
| `BenchmarkSetFsyncEverySec` | `2,042 ns` | ~490k ops/s | `526 B` | Matches `no` throughput while capping data loss at <=1 second. |
| `BenchmarkSetFsyncAlways` | `554,294 ns` | ~1,800 ops/s | `653 B` | Per-write `fsync` costs **271x** more latency for zero-loss durability. |
| `BenchmarkWALReplay10k` | `8.74 ms` | ~1.14M frames/s | `2.99 MB` | Full CRC32 validation and replay of 10,000 WAL frames. |

## Quick start

### 1. Run the Go RESP2 TCP server

Start the server on port `6380`:

```bash
cd snippets/systems/mini-redis/go
go run ./cmd/miniredis -addr 127.0.0.1:6380 -dir /tmp/miniredis-data -fsync everysec
```

Connect with `redis-cli` (or `nc 127.0.0.1 6380`):

```bash
redis-cli -p 6380 PING
redis-cli -p 6380 SET session:42 "alice" EX 30
redis-cli -p 6380 GET session:42
redis-cli -p 6380 TTL session:42
redis-cli -p 6380 COMPACT
redis-cli -p 6380 INFO
```

### 2. Launch the interactive visual lab

Open `demo.html` directly in a browser for the standalone JS simulation, or run the live Go HTTP backend to inspect real on-disk `wal.log` frames:

```bash
cd snippets/systems/mini-redis/go
go run ./cmd/demo -addr 127.0.0.1:8088
```

Visit `http://127.0.0.1:8088`. Click **Seed Workload (Bloat WAL)**, then test **Crash + Torn Tail**, **Recover from WAL**, **Atomic Compact WAL**, and **Crash + Mid-Log Bit-Rot**.

### 3. Run all Go and Python tests

```bash
# Go tests (race detector + benchmarks)
cd snippets/systems/mini-redis/go
go vet ./...
CGO_ENABLED=1 go test -race -v -count=1 ./...
go test -bench=. -benchmem .

# Python parity tests
cd snippets/systems/mini-redis
python3 -m unittest discover -s . -p "test_*.py" -v
```

## Scope boundaries

This implementation focuses on single-node storage durability.
It omits clustering, Raft replication, RDB snapshots, Redis compound data structures, Lua scripting, transactions, and `maxmemory` eviction.

## Key learnings

- **Never persist relative TTLs in a WAL:** Storing absolute Unix epoch timestamps (`ExpireAtMs`) guarantees keys that expire while a server is offline never resurrect on replay.
- **Distinguish torn tails from mid-log corruption:** Truncating a partial trailing frame recovers safely from `SIGKILL`, whereas failing fast (`ErrCorruptWAL`) on mid-log CRC failures prevents silent data corruption.
- **Atomic `rename` is not durable without directory `fsync`:** After `fsync(tmpFile)` and `os.Rename(tmp, wal.log)`, you must `fsync` the parent directory so the new inode entry survives sudden power loss.
- **`everysec` beats `always` by two orders of magnitude:** Benchmarks show `FsyncAlways` is ~271x slower than `FsyncEverySec`, which explains why Redis defaults to `appendfsync everysec` with a 1-second Recovery Point Objective (RPO).
- **Single-writer actors simplify online compaction:** Routing mutations through one goroutine eliminates hot-path mutexes and lets compaction capture concurrent writes in a simple ordered delta slice.
- **Injectable clocks eliminate flaky storage tests:** Passing `FakeClock` into the engine verifies passive TTL, active sampling, and 60-second downtime replay deterministically in under 5 milliseconds.
