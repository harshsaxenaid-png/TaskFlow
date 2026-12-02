# TaskFlow — Phase 8 Benchmark Summary

## Environment & Configuration

- **Host**: `Darwin 23.6.0 (arm64)`, `Apple M1` (8 CPU cores, 8.0 GB RAM)
- **Docker**: 8 CPUs, 3.83 GB RAM allocated
- **Runtime**: Python `3.13.1`, PostgreSQL `16.16`, Redis `7.4.12`
- **Isolation**: Dedicated Compose project `taskflow_bench` (`benchmarks/docker-compose.bench.yml`) on ports `18000` (Nginx), `15432` (PostgreSQL), `16379` (Redis), separate volumes `bench_postgres_data` and `bench_redis_data`
- **Benchmarked Revision**: `4e65309`

*(These are local laptop measurements for engineering evaluation, not production capacity guarantees.)*

## Results Overview

| Scenario | Configuration | Workload | Throughput | Latency or Makespan | Unexpected Errors |
|---|---|---|---|---|---|
| API Scaling (`api=1`, read) | 1 API, Nginx, `u=20`, `20s` | `GET /api/v1/jobs/[id]` | 172.80 accepted req/s | mean 64.6 ms, p95 300 ms | 0 / 3,456 |
| API Scaling (`api=2`, read) | 2 APIs, Nginx, `u=20`, `20s` | `GET /api/v1/jobs/[id]` | 313.20 accepted req/s (1.81x) | mean 11.72 ms, p95 22 ms | 0 / 6,264 |
| API Scaling (`api=3`, read) | 3 APIs, Nginx, `u=20`, `20s` | `GET /api/v1/jobs/[id]` | 294.20 accepted req/s | mean 16.88 ms, p95 49 ms | 0 / 5,884 |
| API Scaling (`api=1..3`, read) | `u=60`, `20s` × 3 reps | `GET /api/v1/jobs/[id]` | Median: 360.1 (`1`), 287.4 (`2`), 213.8 (`3`) req/s | Median p95: 250 / 450 / 780 ms | 0 (`1`), 0–1 (`2,3`) |
| API Mixed (`api=1..3`, 70/30) | `u=30`, `20s` | 70% GET / 30% POST | 146.1 (`1`), 118.85 (`2`), 138.2 (`3`) req/s | p95: 340 / 650 / 590 ms | 0 (`1,2`), 1 (`3`) |
| Worker Concurrency (`1x1`) | 1 worker, `concurrency=1` | 60 × `generate_report(0.5s)` | 1.855 completed jobs/s | 32.346s drain makespan | 0 / 60 |
| Worker Concurrency (`1x3`) | 1 worker, `concurrency=3` | 60 × `generate_report(0.5s)` | 5.174 completed jobs/s (**2.79x** vs `1x1`) | 11.596s drain makespan | 0 / 60 |
| Worker Scaling (`2x3`) | 2 workers, `concurrency=3` | 60 × `generate_report(0.5s)` | 8.331 completed jobs/s (**1.61x** vs `1x3`) | 7.202s drain makespan | 0 / 60 |
| Worker Scaling (`3x3`) | 3 workers, `concurrency=3` | 60 × `generate_report(0.5s)` | 11.827 completed jobs/s (**2.29x** vs `1x3`) | 5.073s drain makespan | 0 / 60 |
| Token Bucket Lua (`c=50`) | Direct Redis Lua (accepted / sat.) | 1,000 decisions | 11,007 / 13,328 decisions/s | p95: 4.49 / 3.89 ms (136 B primary key) | 0 |
| Sliding Window Lua (`c=50`) | Direct Redis Lua (accepted / sat.) | 1,000 decisions | 12,458 / 14,126 decisions/s | p95: 4.50 / 3.62 ms (1,880 B/50-entry ZSET + aux `seq` key) | 0 |
| Distributed Rate Limit (HTTP) | 3 APIs via Nginx (`bench-tb`, `bench-sw`) | 20 TB + 16 SW concurrent | 10/20 TB + 8/16 SW accepted | TB refilled after 1.6s; `19 == 19` DB jobs | 0 leaked jobs |
| Worker Crash Recovery | 2 workers (`c=3`), `docker kill` 1 worker | 18 jobs (12 × 4s + 6 flaky) | 18/18 completed, 0 stranded | 21.04s kill-to-all-terminal | 0 lost jobs |
| Stress / Spike (`u=80`) | 3 APIs, `cap=150, refill=40/s`, `max=80` | 20s burst (`13,163` total responses incl. teardown drain; `12,893` in CSV window) | 661.39 offered RPS (CSV); 921 accepted | p50 43 ms, p95 250 ms, p99 1,000 ms; `12,228` × 429 | 14 × 503 |
| Short Endurance (`300s`) | 2 APIs, 2 workers, `u=15` | 5m sustained 70/30 mixed (`22,419` total responses; `22,401` in CSV) | 74.79 req/s (`22,417` accepted) | mean 23.2 ms, p95 41.0 ms, p99 410.0 ms | 2 / 22,419 (0.009%) |
| Redis Outage | Bench Redis stopped & restored | `POST` + `GET` during outage | Fail-closed `503`, `0` leaked jobs | Resumed `201` -> `completed` | 0 |

## Key Engineering Observations

- **API Scaling & Shared Bottlenecks**: At moderate load (`u=20`), scaling from 1 to 2 API replicas increased read throughput from `172.8` to `313.2` req/s (`1.81x`) with `p95` dropping from `300 ms` to `22 ms` and exact Round Robin distribution (`3,132 / 3,132`). At `u=60` and `api=3` on a shared 8-core Docker Desktop VM, single PostgreSQL/Redis + uvicorn worker contention reduced median throughput (`360.1 -> 287.4 -> 213.8` req/s). Under mixed 70/30 workloads, the PostgreSQL `admission_control` `FOR UPDATE` lock intentionally serializes writes (`118.85–146.1` req/s).
- **Worker Concurrency vs Horizontal Scaling**: AsyncIO (`1x3` vs `1x1`) yielded `2.79x` speedup on I/O-bound tasks (`32.35s -> 11.60s` drain makespan; e2e job latency p50/p95 `20.35s/33.45s -> 10.12s/13.86s`, mean queue wait `19.66s -> 9.36s`). Adding independent worker processes (`3x3` vs `1x3`) yielded `2.29x` additional speedup (`11.60s -> 5.07s` drain makespan; e2e p50/p95 `6.78s/7.80s`, mean queue wait `6.24s`).
- **Rate-Limiter Memory & Latency**: Both Lua scripts sustain `11k–14k` Redis decisions/s at `c=50` (`p95 < 4.5 ms`). Token Bucket uses constant `O(1)` primary key memory (`136 B`), whereas Sliding Window Log uses `O(N)` ZSET memory (`1,880 B` for 50 timestamps) plus a small auxiliary monotonic `seq` string key per client identity.
- **Endurance Stability**: Over 5 minutes (`22,417 / 22,419` accepted requests, `99.991%`), `outstanding` stayed between `0–2`, worker memory remained flat (`48.1 -> 50.4 MiB`), and latency did not degrade (`p95 = 41.0 ms`, `p99 = 410.0 ms`).

## Resume-Ready Engineering Results

*(Measured on a local Apple M1 Docker environment; not production capacity guarantees.)*

- **Distributed Task Execution & Scaling**: Built an asynchronous task queue with FastAPI, PostgreSQL, Redis Streams, and Sorted Sets, achieving `2.79x` AsyncIO concurrency speedup (`1.86 -> 5.17` completed jobs/s) and `2.29x` horizontal worker scaling (`5.17 -> 11.83` completed jobs/s across 3 workers) with zero failed jobs.
- **Fault-Tolerant Execution**: Implemented renewable PostgreSQL leases, monotonic fencing tokens, delivery generations, Full Jitter retries, `XAUTOCLAIM`, and reconciliation; verified `18/18` job completion (`3/3` actively leased jobs recovered, `21.04s` kill-to-all-terminal) after forced `docker kill` of a live worker.
- **Atomic Distributed Rate Limiting**: Engineered Redis Lua Token Bucket (`O(1)`, `136 B` primary key, `11k–13.3k` Redis decisions/s) and Exact Sliding Window Log (`O(log N + M)`, `12.5k–14.1k` Redis decisions/s) enforced consistently across 3 Nginx-balanced API replicas with fail-closed `503` protection during Redis outages.
- **Concurrency-Safe Admission & Idempotency**: Enforced transactional PostgreSQL `MAX_OUTSTANDING_JOBS` admission control and SHA-256 `Idempotency-Key` deduplication (`409` on conflict), sustaining `22,417 / 22,419` accepted HTTP requests (`99.991%`, `p95 = 41 ms`) over a 5-minute endurance run.

