---
title: LLM Token-Saving CLI Output Proxy (snip)
category: ai-agents
language: Go + HTML
date: 2026-12-11
summary: Zero-dependency Go CLI proxy and library that cuts noisy command output by 70–95% using an O(n) ANSI/CR sanitizer, Drain-lite template folding, error-pinned token budgeting, and a lossless raw-log escape hatch.
tags: [ai-agents, go, cli, context-engineering, token-optimization, ansi, html-demo]
---

# LLM Token-Saving CLI Output Proxy (`snip`)

Verbose build logs, test runs, and `git diff` output burn thousands of Large Language Model (LLM) context tokens on noise.
Progress bars, American National Standards Institute (ANSI) color codes, and hundreds of passing tests crowd out the one error line that matters.

`snip` is a zero-dependency Go Command-Line Interface (CLI) proxy that compresses noisy command output before an AI agent reads it.
It removes terminal noise in linear time, folds repetitive logs, and pins every failure line first.
When compression drops lines, it saves the exact raw log on disk as a lossless escape hatch.

## The problem and why common workarounds fail

Coding agents execute shell commands dozens of times per task.
Without deterministic compression, raw terminal output degrades agent accuracy and inflates API latency and cost.

Common shortcuts fail in predictable ways:

- **Naive `head -n` truncation:** Cutting from the top deletes the compiler error or test summary at the bottom. The agent then re-runs the command blindly and wastes more tokens.
- **LLM-in-the-loop log summarization:** Sending CLI output to a small model adds 500–2000ms per command and risks hallucinated file paths or line numbers.
- **Regex ANSI stripping with `bufio.Scanner`:** Regex chains miss Operating System Command (OSC) 8 hyperlinks and carriage-return (`\r`) progress bars. Go's `bufio.Scanner` also fails on lines over 64 KiB, such as minified JavaScript stack traces.
- **Silent log deletion:** Dropping raw output completely forces an agent to re-run a slow build if it needs one extra stack frame.

## Six-stage deterministic pipeline

`snip` processes raw bytes through six deterministic stages with zero external dependencies.

Every command passes through terminal sanitization, mode detection, semantic folding, structural deduplication, priority token budgeting, and optional raw-log spillover.

```mermaid
flowchart TD
    Raw["Raw Subprocess / Stdin Bytes<br/>(capped at 16 MiB, exact exit code preserved)"] --> S1["1. O(n) Terminal Sanitizer<br/>Strip CSI/OSC escapes, collapse \\r frames, bound giant lines"]
    S1 --> S2["2. Auto Mode Detector<br/>Inspect command hint, then sniff content"]
    S2 --> S3["3. Mode Filter + Signal Pinning<br/>Fold pass/cache chatter; pin FAIL, panics, file:line errors"]
    S3 --> S4["4. Drain-Lite Template Dedup<br/>Mask UUID/TS/IP/HEX/NUM; fold bursts & interleaved spam"]
    S4 --> S5["5. 3-Zone Priority Token Budgeter<br/>Zone 1: Pinned errors -> Zone 2: Head (20%) -> Zone 3: Tail (80%)"]
    S5 --> S6["6. Lossless Raw-Log Spillover<br/>Write exact raw bytes to disk + emit 1-line path & savings footer"]
```

### Core design invariants

- **Single-pass byte state machine (`sanitize.go`):** Handles Control Sequence Introducer (CSI) colors, OSC 8 hyperlinks, `\r` overwrites, and `\b` backspaces in `O(n)` time with one allocation.
- **Benign test names stay folded (`compress.go`):** `test` mode checks `--- PASS:` and `=== RUN` markers before generic error keywords. A passing `TestCircuitOpenError` folds instead of triggering a false failure alert.
- **Zero-regex Drain-lite normalization (`dedup.go`):** Replaces Universally Unique Identifiers (UUIDs), timestamps, IPv4 addresses, durations, hex hashes, and numbers in one pass. That guarantees linear time with zero regex backtracking.
- **Priority budgeting protects buried errors (`compress.go`):** Zone 1 reserves every pinned failure anchor and its surrounding context lines before allocating remaining tokens to the head and tail.
- **Progressive disclosure escape hatch (`compress.go`):** Whenever compression drops content, `snip` writes the exact uncompressed bytes to disk and prints the path in a 1-line footer.

## Where this proxy applies and its limits

Use `snip` when an AI agent or Continuous Integration (CI) script runs non-interactive commands that emit verbose logs.

### High-value scenarios

| Scenario | Noise source | What `snip` preserves |
| :--- | :--- | :--- |
| **Test suites (`go test`, `pytest`, `jest`, `cargo test`)** | Hundreds of `=== RUN` and `--- PASS` lines | Exact pass/skip counts plus 100% of `FAIL` blocks and assertion diffs. |
| **Container and compiler builds (`docker`, `cargo`, `tsc`)** | Cached layers, download bars, `\r` spinner frames | Every `file:line:col` compiler diagnostic and exit failure. |
| **Git inspection (`git status`, `git diff`)** | Repetitive `(use "git add...")` hints and `index` SHAs | File paths, `@@` hunk headers, and changed lines. |
| **Service log storms** | Repeated warnings with unique UUIDs and timestamps | One concrete example per template, exact fold count, and every `ERROR` or `panic:`. |

### Explicit boundaries

- **Interactive terminal programs:** Do not wrap full-screen Teletype (TTY) apps such as `vim`, `htop`, or `less`. `snip` captures non-interactive streams.
- **Exact billing token counts:** `EstimateTokens` uses a zero-allocation Byte-Pair Encoding (BPE) heuristic tuned within ~5–10% of modern tokenizers. Use a model-specific BPE library if you need exact billing totals.
- **Memory safety cap:** Subprocess capture caps in-memory buffering at 16 MiB while still draining the pipe so runaway commands cannot cause a deadlock or Out-Of-Memory (OOM) crash.

## Measured performance

Benchmarks run on an Intel i7-1185G7 laptop CPU (`go test -bench=. -benchmem`):

| Benchmark | Workload | Throughput | Allocations |
| :--- | :--- | :--- | :--- |
| `BenchmarkEstimateTokens` | JSON structured log stream | `357 MB/s` | `0 B/op`, `0 allocs/op` |
| `BenchmarkSanitizeTerminalBytes` | 2,000 ANSI + `\r` progress lines | `149 MB/s` | `1 alloc/op` |
| `BenchmarkCompressLargeTestLog` | Full 6-stage pipeline on 2,000-line `go test -v` | `57 MB/s` (`1.6 ms`) | End-to-end with dedup + budget |

## Run the interactive HTML lab (`demo.html`)

Test all four compression profiles visually in your browser or connect `demo.html` to the live Go server.

### Option A: Zero-setup browser mode

Open `demo.html` directly from your terminal or file manager:

```bash
xdg-open snippets/ai-agents/llm-token-proxy/demo.html
```

Standalone mode runs a matching JavaScript mirror inside the page.

### Option B: Live Go engine

Prerequisites: Go 1.24+.

1. Start the local Go demo server:
   ```bash
   cd snippets/ai-agents/llm-token-proxy
   go run ./cmd/demo
   ```
2. Open `http://127.0.0.1:8765` in your browser and confirm the top badge shows **Live Go Engine**.
3. Click any of the four preset buttons or click **Run Real `go test -v`** to inspect real Go subprocess compression and microsecond latency.

## Use the `snip` CLI

Prerequisites: Go 1.24+.

1. Wrap a command directly while preserving its exact exit code:
   ```bash
   cd snippets/ai-agents/llm-token-proxy
   go run ./cmd/snip -stats -- go test -v -count=1 .
   ```
2. Filter piped output from any tool:
   ```bash
   git diff | go run ./cmd/snip -mode git -max-tokens 800
   ```
3. Emit structured JSON for Model Context Protocol (MCP) tools or custom agent harnesses:
   ```bash
   go run ./cmd/snip -json -- go test -v ./...
   ```

## Run tests and benchmarks

Prerequisites: Go 1.24+ (and optional `golangci-lint`).

1. Run static analysis and the 11 deterministic unit tests:
   ```bash
   cd snippets/ai-agents/llm-token-proxy
   go vet ./...
   go test -v -count=1 ./...
   ```
   Expected result: all 11 `Test*` functions report `PASS`.
2. Run throughput benchmarks and the linter:
   ```bash
   go test -bench=. -benchmem .
   golangci-lint run ./...
   ```

## Key learnings

Building `snip` highlights five practical lessons for agent context engineering:

- **Deterministic compression beats model-based summarization:** A single-pass Go pipeline runs in ~1 ms with zero hallucinated line numbers and predictable exit codes.
- **Emulate `\r` before splitting lines:** Progress bars rewrite one line hundreds of times. Resolving carriage returns at the byte layer removes megabytes of noise before parsing starts.
- **Pin errors before budgeting tokens:** A 3-zone allocator (Pinned Signals, Head, Tail) guarantees a buried failure in line 1,000 survives even a 180-token cap.
- **Pair compression with a raw-log escape hatch:** Saving full raw bytes to disk turns lossy compression into progressive disclosure. The agent gets 90% savings by default without losing inspectability.
- **Classify pass markers before error keywords:** Real test suites contain names like `TestCircuitOpenError`. Domain-aware filtering must fold explicit `PASS` lines before generic keyword scanning runs.

## Files

| File | Purpose |
| :--- | :--- |
| `sanitize.go` | `O(n)` byte state machine for ANSI CSI/OSC removal, `\r`/`\b` emulation, and UTF-8 bounded line splitting |
| `tokens.go` | Zero-allocation, BPE-calibrated token estimator for code and prose |
| `dedup.go` | Hand-rolled Drain-lite structural template normalizer (UUID, timestamp, IPv4, duration, hex, numbers) |
| `compress.go` | Composable 6-stage pipeline: auto mode detection, semantic filters, signal pinning, 3-zone budgeter, raw spillover |
| `runner.go` | Bounded subprocess runner preserving exact exit codes plus `io.Reader` pipe helper |
| `compress_test.go` | 11 deterministic unit/edge-case tests plus 3 throughput benchmarks |
| `cmd/snip/main.go` | Runnable CLI supporting wrapper mode, pipe mode, and `--json` agent output |
| `cmd/demo/main.go` | Local Go `net/http` server wiring `demo.html` to the live Go engine |
| `demo.html` | Interactive Tokyo Night visual lab (standalone browser mirror or live Go engine) |
