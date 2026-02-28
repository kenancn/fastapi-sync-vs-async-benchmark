# FastAPI Real-world Sync vs Async Benchmark

This suite benchmarks FastAPI sync (`def`) vs async (`async def`) using **real PostgreSQL queries**.

No `asyncio.sleep()`. Real point lookups, search queries, and mixed CPU+DB workloads.

## What is tested

- `db_user`: point lookup (`SELECT ... WHERE id = ?`)
- `db_search`: text search with limit (`ILIKE + ORDER + LIMIT`)
- `mixed_db_cpu`: DB lookup + CPU hash work
  - `sync`
  - `async` (inline CPU, intentionally blocks event loop)
  - `async_offload` (`asyncio.to_thread` for CPU offload)

## Requirements

- Python 3.11+
- Docker (for PostgreSQL)
- [hey](https://github.com/rakyll/hey) — HTTP load testing tool

Install `hey` (requires Go):

```bash
go install github.com/rakyll/hey@latest
```

Or download a prebuilt binary from the [releases page](https://github.com/rakyll/hey/releases).

## Setup

```bash
cd benchmarks/fastapi-realworld-sync-async
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Start PostgreSQL (creates and seeds the `users` table with 50,000 rows):

```bash
docker compose up -d
```

Wait a few seconds for the database to be ready, then run the benchmark.

## Run benchmark

Workers=1:

```bash
source .venv/bin/activate
python run_realworld_benchmark.py \
  --workers 1 \
  --duration 15 \
  --repeats 3 \
  --concurrency 10,50,100,200 \
  --include-offload \
  --sync-pool-min 1 --sync-pool-max 16 \
  --async-pool-min 1 --async-pool-max 16
```

Workers=4:

```bash
source .venv/bin/activate
python run_realworld_benchmark.py \
  --workers 4 \
  --duration 15 \
  --repeats 3 \
  --concurrency 10,50,100,200 \
  --include-offload \
  --sync-pool-min 1 --sync-pool-max 16 \
  --async-pool-min 1 --async-pool-max 16
```

If `hey` is not on your PATH, pass the full path:

```bash
python run_realworld_benchmark.py --hey-bin /path/to/hey ...
```

## Outputs

Each run creates a timestamped folder inside the `out/` directory:

```
out/fastapi-realworld-sync-async-<timestamp>/
├── raw_runs.csv         # one row per individual run
├── summary.csv          # aggregated mean ± std per (scenario, mode, concurrency)
├── report.md            # human-readable summary with headline comparisons
├── throughput_req_s.png
├── latency_p95_ms.png
├── error_rate_pct.png
├── cpu_avg_pct.png
└── env-info.json        # CPU, RAM, OS, Python version
```

## Pool config

Both sync and async paths use the same connection limits by default: `min=1, max=16`. A `BoundedSemaphore(16)` gates the sync path to prevent thread pool exhaustion under high concurrency.

You can adjust pool sizes via CLI flags:

```bash
--sync-pool-min 1 --sync-pool-max 32
--async-pool-min 1 --async-pool-max 32
```

## Notes

- Load generator and app run on the same machine. Network latency is not modeled.
- PostgreSQL runs in Docker on the same host. Production DB latency would increase I/O wait times.
- WSL2 networking has some overhead compared to bare-metal Linux.
- The `db_search` workload uses `ILIKE` without a trigram index — this is a deliberate sequential scan to keep both sync and async paths identical.
