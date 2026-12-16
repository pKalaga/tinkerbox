---
title: Holiday Memory Engine (Curation, Safety Gates & Declarative Recipes)
category: architecture
language: Python + Go + HTML
date: 2026-12-16
summary: Zero-dependency Python and Go reference engines modeling billion-user holiday photo recaps—emotional safety gates, perceptual-hash burst dedup, MMR diversity ranking, face-safe collage/Ken Burns JSON recipes, playback invalidation, and lazy-export cost math—paired with an interactive offline HTML lab.
tags: [architecture, distributed-systems, media, curation, python, go, html-demo]
---

# Holiday Memory Engine

Generating a personalized holiday greeting video or collage for every user on a billion-user photo platform fails if servers eagerly transcode a billion MP4 files before holiday eve.
Instead, platforms decouple continuous ingestion-time indexing from lightweight pre-holiday manifest generation, emit a compact **declarative JSON recipe** (`~2–4 KB` per user), render slideshows and collages on the client GPU, and encode MP4 files lazily only when a user taps **Save** or **Share**.

This snippet implements the reference curation, safety, recipe-compilation, playback-validation, rollout-staggering, and capacity-cost model in both **Python** and **Go** with zero external dependencies, plus an interactive browser lab (`demo.html`).

- **Deep-dive writeup:** [How Photo Platforms Generate Personalized Holiday Recaps for a Billion Users](https://pkalaga.github.io/#note=personalized-holiday-photo-recaps)
- **Interactive lab (GitHub Pages):** [Open `demo.html` live](https://pkalaga.github.io/tinkerbox/snippets/architecture/holiday-memory-engine/demo.html)

## What this snippet models

- **Hard emotional safety & privacy gate:** Rejects deleted assets, corrupt EXIF timestamps (such as `1970-01-01`), utility classes (`receipt`, `screenshot`, `document`, `whiteboard`, `sensitive`), hidden people, and hidden date ranges before any visual ranking runs.
- **Burst deduplication:** Collapses near-duplicate shots taken within a tight time window (`<= 90s`) using 64-bit perceptual hash Hamming distance (`<= 8` bits), keeping the highest-scoring frame regardless of shot order.
- **Diversity-aware selection (MMR):** Balances visual quality (`technical_score`, `aesthetic_score`, and user favorites) against event, month, and person novelty while enforcing a hard per-event cap (`max_per_event`) and a cold-start eligibility floor (`min_eligibility_count`).
- **Face-safe declarative recipe compiler:** Emits a `~2.4 KB` JSON storyboard + 4-column collage manifest with pixel-aspect-accurate crop rectangles that keep detected faces intact during collage layout and Ken Burns pan/zoom animation.
- **Playback-time stale-asset validation:** Checks cached pre-generated recipes against live deletions and policy updates when the user opens the card—pruning removed items cleanly or invalidating the card when survivors drop below the eligibility floor.
- **Timezone-staggered rollout & cost model:** Assigns deterministic local-morning rollout cohorts (`08:00` local across `N` days) and compares eager server MP4 rendering against declarative recipes + lazy export across compute, storage, and CDN egress.

## Files

| File | Purpose |
| :--- | :--- |
| `memory_engine.py` | Zero-dependency Python 3.12 reference implementation + CLI smoke run |
| `test_memory_engine.py` | Deterministic `unittest` suite (9 tests covering every invariant) |
| `go/engine.go` | Zero-dependency Go 1.24 port with identical contracts and math |
| `go/engine_test.go` | Deterministic + `-race` concurrent fan-out Go tests (7 tests) |
| `go/cmd/demo/main.go` | Go CLI smoke run matching `memory_engine.py` |
| `demo.html` | Self-contained offline HTML5 Canvas lab (Curation Lab, Live Collage/Ken Burns Player, Billion-User Cost & Wave Simulator) |

## Run & Test

```bash
cd snippets/architecture/holiday-memory-engine

# Python smoke run + unit tests
python3 memory_engine.py
python3 -m unittest discover -s . -p "test_*.py" -v

# Go vet, race-checked tests, and CLI smoke run
(cd go && go vet ./... && go test -v -count=1 -race ./... && go run ./cmd/demo)

# Open the interactive browser lab directly (zero build step, works offline)
open demo.html
```

## Expected Output

```text
Eligible: True | Selected: ['p01', 'p04', 'p06', 'p07', 'p10', 'p11']
Recipe ID: rcp_26c9c26c2f38 | Payload: 2418 bytes
1B-user comparison -> Compute: 16.5x less | Storage: 16.6x less | Egress: 4.8x less
```

## Explicit Boundaries

This reference engine runs in-process on pre-indexed metadata structs so every invariant is transparent and testable without GPUs or distributed storage.
Production platforms additionally maintain continuous ingestion pipelines (face/body embeddings, aesthetic CNNs, OCR/scene classifiers), global CDN caching for shared holiday audio/stickers, and per-tenant quota backpressure on lazy export queues.
