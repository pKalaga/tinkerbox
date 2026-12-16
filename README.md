# tinkerbox

> A living engineering sandbox & snippet showcase — small, sharp, self-contained experiments in systems, developer tooling, frontend craft, algorithms, architecture, and AI workflows.

[![Verify Snippets](https://github.com/pKalaga/tinkerbox/actions/workflows/verify.yml/badge.svg)](https://github.com/pKalaga/tinkerbox/actions/workflows/verify.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Resume & Notes](https://img.shields.io/badge/Site-pkalaga.github.io-7aa2f7.svg)](https://pkalaga.github.io)

Inspired by public craft repositories like `til`, `toybox`, and digital engineering gardens, **tinkerbox** is where ideas become working code fast. Every snippet lives in its own runnable folder with a short write-up covering the *why*, the trade-offs, and how to run or test it.

---

## Snippet Index

<!-- SNIPPET_INDEX:START -->
| Date | Snippet | Category | Language | Summary |
| :--- | :--- | :--- | :--- | :--- |
| `2026-12-16` | [Holiday Memory Engine (Curation, Safety Gates & Declarative Recipes)](snippets/architecture/holiday-memory-engine/) | `architecture` | `Python + Go + HTML` | Zero-dependency Python and Go reference engines modeling billion-user holiday photo recaps—emotional safety gates, perceptual-hash burst dedup, MMR diversity ranking, face-safe collage/Ken Burns JSON recipes, playback invalidation, and lazy-export cost math—paired with an interactive offline HTML lab. |
| `2026-12-11` | [Token Bucket Rate Limiter](snippets/systems/token-bucket-rate-limiter/) | `systems` | `Python` | Thread-safe monotonic-clock token bucket with burst control, retry-after calculation, and injectable clock for deterministic tests. |
| `2026-12-11` | [Mini-Redis KV Store (TTL + WAL Crash Recovery)](snippets/systems/mini-redis/) | `systems` | `Go + Python + HTML` | Zero-dependency Go and Python Redis-style KV store with a single-writer actor loop, CRC32 binary WAL, torn-tail crash recovery, hybrid TTL expiration, atomic log compaction, RESP2 TCP server, and interactive HTML lab. |
| `2026-12-11` | [LLM Token-Saving CLI Output Proxy (snip)](snippets/ai-agents/llm-token-proxy/) | `ai-agents` | `Go + HTML` | Go CLI and library that shorten command output for AI agents by folding repeated logs, prioritizing errors, and saving captured raw output. |
| `2026-12-11` | [Composable Resilience Kit (Circuit Breaker + Bulkhead + Idempotency)](snippets/architecture/resilience-kit/) | `architecture` | `Python + Go + HTML` | Heavily commented Python & Go implementations of Circuit Breaker, Bulkhead, and Idempotency Store with deterministic fault-injection tests and a shared interactive visual HTML lab. |
<!-- SNIPPET_INDEX:END -->

---

## Layout

```text
tinkerbox/
├── snippets/
│   ├── systems/        # Concurrency, rate limiting, networking, distributed systems
│   ├── tooling/        # CLI utilities, Git/CI automation, shell craft
│   ├── frontend/       # Accessible UI patterns, React/TypeScript/CSS experiments
│   ├── algorithms/     # Clean data structures, algorithms, micro-benchmarks
│   ├── architecture/   # LLD/HLD prototypes, state machines, design patterns
│   └── ai-agents/      # Agentic workflows, prompts, evals, MCP tools
├── scripts/
│   ├── new-snippet.sh  # Scaffold a new snippet + auto-update this README
│   ├── sync-index.py   # Rebuild the Snippet Index table from frontmatter
│   └── run-tests.sh    # Run tests across all snippet directories
└── _templates/
    └── SNIPPET_README.md
```

## Adding a New Snippet

Scaffold a self-contained snippet folder and automatically refresh the index table in `README.md`:

```bash
./scripts/new-snippet.sh <category> <slug> "<Title>" [language] [summary]
```

Example:

```bash
./scripts/new-snippet.sh systems consistent-hashing "Consistent Hashing Ring" Python "Minimal hash ring with virtual nodes and deterministic key distribution."
```

Run the local checks any time:

```bash
python3 scripts/sync-index.py --check
./scripts/run-tests.sh
```

---

Crafted by **[Prashanth Kalaga](https://pkalaga.github.io)** · Deeper write-ups live on **[pkalaga.github.io/#notes](https://pkalaga.github.io/#notes)**.
