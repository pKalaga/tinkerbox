---
title: LLM Token-Saving CLI Output Proxy (snip)
category: ai-agents
language: Go + HTML
date: 2026-12-11
summary: Go CLI and library that shorten command output for AI agents by folding repeated logs, prioritizing errors, and saving captured raw output.
tags: [ai-agents, go, cli, context-engineering, token-optimization, ansi, html-demo]
---

# Shorten command output for AI agents with `snip`

`snip` shortens command output for large language model (LLM) agents.
This Go command-line interface (CLI) and library fold repetition and prioritize detected errors within an estimated token budget.
They use only the Go standard library.

## Run a command

You need Go 1.24 or later. From the repository root:

```bash
cd snippets/ai-agents/llm-token-proxy
```

Wrap a command:

```bash
go run ./cmd/snip -stats -- go test -v -count=1 .
```

To pass the child process's exit status directly to your shell, build and run the binary.
`go run` can replace a nonzero program exit status with its own status.

```bash
go build -o ./snip ./cmd/snip
./snip -- go test -v -count=1 .
```

Filter piped output:

```bash
git diff | go run ./cmd/snip -mode git -max-tokens 800
```

Pipe mode does not know the upstream command's exit status. Use wrapper mode when that status matters.

For Model Context Protocol (MCP) integrations, request JSON:

```bash
go run ./cmd/snip -json -- go test -v ./...
```

JSON includes output, mode, exit code, raw-log path, and stage metrics.

## Choose what to keep

`auto` mode checks the command hint first, then samples the first 80 output lines.
Use `-mode` to select a profile explicitly.

| Mode | Removes or folds | Gives priority to |
| :--- | :--- | :--- |
| `test` | Recognized pass, skip, and test-start lines; repeated blank lines | Recognized failure blocks, diagnostics, and failure summaries |
| `build` | Cached layers and compile/download progress | Recognized compiler diagnostics and build errors |
| `git` | `git status` hints and `git diff` index hashes | Diff headers, hunk headers, and recognized errors |
| `generic` | Repeated blank lines and repeated log templates | Recognized errors, panics, tracebacks, and code locations |

For example, `test` mode folds `--- PASS: TestCircuitOpenError` rather than mistaking the name for an error.
All modes can drop content. Check the raw log when exact details matter.

### CLI options

These defaults apply to `cmd/snip`:

| Flag | Default | Effect |
| :--- | :--- | :--- |
| `-mode` | `auto` | Select `auto`, `test`, `build`, `git`, or `generic` |
| `-max-tokens` | `1200` | Set the estimated body budget; use `-1` to disable budget trimming |
| `-max-line-bytes` | `4096` | Keep a 65% prefix and 35% suffix of long lines, plus a marker |
| `-dedup` | `3` | Fold matching templates at this threshold |
| `-context` | `2` | Try to keep this many lines around each prioritized line |
| `-raw-dir` | Temporary directory's `snip-logs` | Save captured raw output |
| `-no-raw-save` | `false` | Disable raw-log writes |
| `-stats` | `false` | Show the savings footer even without compression |
| `-json` | `false` | Emit a structured result |
| `-timeout` | `0` | Limit command runtime, for example `2m`; `0` disables the timeout |

For the library, set `RawLogDir` to enable saving; `Options{}` leaves it disabled.
For both interfaces, zero context selects two lines; negative context disables it.
Line limits under 64 bytes keep only a UTF-8-safe prefix without a marker.

### Limits and raw logs

If detected errors exceed the budget, some are omitted. Omission markers and the footer can exceed the target.

Token counts approximate byte-pair encoding (BPE), not billing totals. Short output may grow.

Command capture keeps 16 MiB, then discards bytes while draining output.
Pipe mode reads its limit plus one byte; the CLI limit is 16 MiB.
Discarded bytes are lost.

Unless disabled, the CLI attempts a raw-log save after folding, truncation, omissions, or removal of more than 32 terminal bytes.
Smaller formatting changes alone do not trigger saving.

Logs preserve captured bytes, including capture-limit notices, not bytes discarded earlier.
Write failures silently leave the raw-log path empty.
New log directories use mode `0700`; new files use `0600`. Logs can contain sensitive data.

Use non-interactive commands, not `vim`, `htop`, or `less`. `snip` buffers output; it does not stream results.

## How compression works

Six stages select existing text without asking a model to summarize it:

1. **Clean terminal output.** Strip terminal escapes, collapse `\r` progress frames, and apply byte-level backspaces.
2. **Detect the mode.** Check the command hint, then sample output.
3. **Filter routine lines.** Summarize progress and mark recognized diagnostics as **pinned**, meaning higher priority during budgeting.
4. **Fold repeated templates.** Mask changing values to group similar lines; exclude pinned lines.
5. **Apply the budget.** Select pinned lines, nearby context, then the start and end. Keep their original order.
6. **Save and report.** Optionally save captured raw bytes and append savings.

The sanitizer runs in `O(n)` time with one buffer allocation.
It handles control sequence introducer (CSI) escapes and operating system command (OSC) hyperlinks, but is not a full terminal emulator.
Backspace removes one byte, not a Unicode character.
The splitter avoids `bufio.Scanner`'s default 64 KiB limit and preserves UTF-8 boundaries when truncating valid text.

The single-pass template scanner draws on the Drain log-parsing algorithm without regex replacement chains.
It masks universally unique identifiers (UUIDs), timestamps, IPv4-like addresses, durations, hex values, and numbers.
For example, `retry attempt=1` and `retry attempt=2` both become `retry attempt=<NUM>`.

Adjacent matches retain one example and a count. Interleaved matches retain up to the threshold per template, then report suppression totals.
After reserving omission-marker space and selecting pinned lines and context, budgeting assigns roughly 20% of the remainder to the start.
The end receives the rest, with exceptions for small budgets. Unlike `head` or `tail`, this can retain a diagnostic mid-log.

## Try the browser demo

Try four presets: tests, builds, Git output, and service logs. Edit input or adjust compression controls.

### Standalone preview

From the snippet directory, open the page:

```bash
xdg-open demo.html
```

This simplified JavaScript preview differs from Go in detection, token estimates, and folding. It does not save raw logs.

### Live Go engine

Start the local server with Go 1.24 or later:

```bash
go run ./cmd/demo
```

Open `http://127.0.0.1:8765` and check for the **Live Go Engine** badge.
Choose a preset or select **Run Go tests** to capture this package's `go test -v -count=1 .` output.

Compression requests have a 4 MiB limit and do not save raw logs.
The test endpoint runs only the fixed command, with a 15-second timeout and optional logs in the temporary `snip-demo-logs` directory.

## Run checks and benchmarks

From the snippet directory, run static analysis and the 11 tests:

```bash
go vet ./...
go test -v -count=1 ./...
```

Run the three benchmarks:

```bash
go test -bench=. -benchmem .
```

If you have `golangci-lint`, run `golangci-lint run ./...`.

The original benchmark results used an Intel i7-1185G7. Results vary by machine and input.

| Benchmark | Input | Reported result |
| :--- | :--- | :--- |
| `BenchmarkEstimateTokens` | Structured JSON logs | `357 MB/s`, `0 B/op`, `0 allocs/op` |
| `BenchmarkSanitizeTerminalBytes` | 2,000 lines with terminal escapes and `\r` frames | `149 MB/s`, `1 alloc/op` |
| `BenchmarkCompressLargeTestLog` | 2,000-line verbose Go test log | `57 MB/s`, about `1.6 ms` per operation |

## Find the implementation

Each file handles one part of capture, compression, or presentation:

| File | Responsibility |
| :--- | :--- |
| `sanitize.go` | Terminal cleanup and long-line truncation |
| `tokens.go` | Allocation-free token estimation |
| `dedup.go` | Template normalization |
| `compress.go` | Mode filters, folding, budgeting, raw-log writes, and metrics |
| `runner.go` | Bounded command capture and reader input |
| `compress_test.go` | 11 tests and three benchmarks |
| `cmd/snip/main.go` | Command wrapper, pipe input, and JSON output |
| `cmd/demo/main.go` | Local HTTP demo server |
| `demo.html` | Browser preview and live-engine interface |
