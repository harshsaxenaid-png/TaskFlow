# TaskFlow — Distributed Task Processing Engine & Advanced API Rate Limiter

TaskFlow is a distributed background task processing engine and API rate-limiting platform built with FastAPI, PostgreSQL, Redis Streams, Redis Sorted Sets, AsyncIO workers, Nginx, and Streamlit. It reliably schedules and executes asynchronous jobs across horizontally scalable workers with automatic crash recovery, priority and delayed scheduling, transactional admission control, and atomic distributed rate limiting.

## A. Project Overview

Modern backend systems need to decouple slow or failure-prone work from synchronous HTTP request paths while protecting API and database tiers from traffic bursts, duplicate retries, and worker crashes. TaskFlow solves this by separating:

1. **Ingress & Quota Protection**: Nginx Round Robin load balancing across stateless FastAPI replicas backed by atomic Redis Lua Token Bucket and Exact Sliding Window Log rate limiters.
2. **Durable Admission & Idempotency**: PostgreSQL persistence with atomic `Idempotency-Key` deduplication and transactional `MAX_OUTSTANDING_JOBS` admission control.
3. **Priority & Delayed Scheduling**: Redis Sorted Sets and atomic Lua promotion/dispatch into bounded Redis Streams consumer groups.
4. **Fault-Tolerant Execution**: Concurrent AsyncIO workers with renewable PostgreSQL leases, monotonic fencing tokens, delivery generations, Full Jitter retries, cooperative timeouts, `XAUTOCLAIM` crash recovery, PostgreSQL–Redis reconciliation, and an idempotent Dead Letter Queue.

## B. Engineering Highlights

- **Distributed Task Execution**: Redis Streams consumer groups (`XREADGROUP`) with AsyncIO semaphore-bounded worker concurrency and independent horizontal worker scaling.
- **Priority & Delayed Scheduling**: Priority-ordered Ready Sorted Set (with FIFO tie-breaking) and timestamp-ordered Delayed Sorted Set promoted atomically via Redis Lua (`TIME`) with bounded stream backlog gating.
- **Fault Tolerance & Execution Safety**: Renewable PostgreSQL leases, monotonic fencing tokens, delivery generations, capped exponential backoff with Full Jitter, cooperative `asyncio.timeout()`, `XAUTOCLAIM` abandoned-message recovery, periodic PostgreSQL–Redis reconciliation, and idempotent DLQ publication.
- **API Idempotency & Admission Control**: Canonical SHA-256 request fingerprinting with PostgreSQL unique `Idempotency-Key` enforcement (`200` replay, `409` conflict) and singleton `SELECT ... FOR UPDATE` queue capacity enforcement (`503 queue_full`).
- **Distributed Rate Limiting & Load Balancing**: Atomic Redis Lua Token Bucket (`O(1)`) and Exact Sliding Window Log (`O(log N + M)`) across Nginx-balanced FastAPI replicas (`resolver 127.0.0.11 valid=5s`), failing closed (`503`) on Redis unavailability.
- **Monitoring Console**: Five-section Streamlit infrastructure dashboard (`http://localhost:8501`) consuming `/api/v1/metrics` and `/api/v1/jobs` over HTTP with heartbeat-based service liveness and shared application latency histograms.

## C. Architecture Diagram

```mermaid
flowchart LR
    C[Clients / Dashboard] --> N[Nginx :8000<br/>Round Robin + Dynamic DNS]
    N --> A[FastAPI Replicas<br/>Rate Limit + Latency + Idempotency]
    A -->|Atomic Lua| RL[(Redis<br/>Rate Limiter State)]
    A -->|FOR UPDATE + Persist| PG[(PostgreSQL<br/>Jobs, Leases, Admission Lock)]
    A -->|Lua Enqueue| Z[(Redis Sorted Sets<br/>Ready & Delayed)]
    Z -->|Lua Promote & Dispatch| S[Scheduler & Reconciler]
    S -->|XADD| ST[(Redis Streams<br/>Consumer Group)]
    S -->|Repair / Recover| PG
    ST -->|XREADGROUP / XAUTOCLAIM| W[AsyncIO Workers<br/>Leases, Heartbeats, Retries]
    W -->|Fenced Updates| PG
    W -->|Retry ZSET| Z
    W -->|Terminal Failure| DLQ[(Dead Letter Queue<br/>Stream + Published Marker)]
    D[Streamlit Dashboard :8501] -->|HTTP| N
```

## D. Core Technical Decisions

- **Redis Streams instead of an in-memory queue**: Consumer groups, pending-entry lists (`XPENDING`), and `XAUTOCLAIM` survive worker crashes and support multi-process horizontal scaling.
- **Redis Sorted Sets for priority and delayed scheduling**: Enables `O(log N)` priority/FIFO ordering and server-time delayed promotion via Lua without polling PostgreSQL on every tick.
- **PostgreSQL leases and fencing tokens**: Prevents split-brain workers from overwriting newer execution state after lease expiration or GC/network pauses.
- **Full Jitter retry backoff**: Spreads transient retry attempts across `[0, min(max_delay, base * 2^attempt)]` to prevent synchronized retry storms.
- **PostgreSQL uniqueness for idempotency**: Guarantees duplicate-free job creation under concurrent identical submissions without a separate distributed lock service.
- **Redis Lua for distributed rate limiting**: Evaluates and updates Token Bucket / Sliding Window state in a single atomic Redis operation using Redis server `TIME`.
- **Transactional PostgreSQL admission control**: `SELECT ... FOR UPDATE` on `admission_control` guarantees `pending + running <= MAX_OUTSTANDING_JOBS` across concurrent API replicas, trading write serialization under extreme bursts for strict correctness.

## E. Performance Results (Phase 8 Isolated Benchmarks)

Measured on `Apple M1` (8 cores, 8 GB RAM; Docker 8 CPUs / 3.83 GB RAM), Python `3.13.1`, PostgreSQL `16.16`, Redis `7.4.12`, using an isolated Compose stack (`benchmarks/docker-compose.bench.yml`, revision `4e65309`). These are local laptop measurements, not production capacity guarantees. Full details: [benchmarks/results/summary.md](benchmarks/results/summary.md).

| Benchmark | Configuration | Measured Throughput | Latency / Makespan | Unexpected Errors |
|---|---|---|---|---|
| **Worker AsyncIO Concurrency** | 60 × `generate_report(0.5s)`, `1×1` vs `1×3` | `1.855` → `5.174` jobs/s (**2.79×**) | `32.35s` → `11.60s` drain makespan | `0 / 60` |
| **Worker Horizontal Scaling** | 60 × `generate_report(0.5s)`, `1×3` vs `2×3` vs `3×3` | `5.174` → `8.331` (**1.61×**) → `11.827` (**2.29×**) jobs/s | `11.60s` → `7.20s` → `5.07s` | `0 / 60` |
| **API Read Scaling (`u=20`)** | 1 vs 2 vs 3 APIs via Nginx (`read_job`) | `172.8` → `313.2` (**1.81×**) → `294.2` req/s | `p95`: `300ms` → `22ms` → `49ms` | `0` |
| **Token Bucket Lua (`c=50`)** | 1,000 direct Redis Lua decisions (accepted / saturated) | `11,007` / `13,328` decisions/s | `p95`: `4.49ms` / `3.89ms` (`136 B`/key) | `0` |
| **Sliding Window Lua (`c=50`)** | 1,000 direct Redis Lua decisions (accepted / saturated) | `12,458` / `14,126` decisions/s | `p95`: `4.50ms` / `3.62ms` (`1,880 B`/50-entry ZSET + aux `seq`) | `0` |
| **Worker Crash Recovery** | 2 workers (`c=3`), 18 jobs, `docker kill` 1 worker | `18/18` completed (`3/3` interrupted recovered) | `21.04s` kill-to-all-terminal | `0` lost jobs |
| **Short Endurance (`300s`)** | 2 APIs, 2 workers, `u=15` 70/30 mixed | `74.79` req/s (`22,417 / 22,419` accepted) | `mean 23.2ms`, `p95 41.0ms`, `p99 410.0ms` | `2 / 22,419` (`0.009%`) |
| **Redis Outage** | Bench Redis stopped during `POST`/`GET`, then restored | Fail-closed `503`, `0` leaked jobs | Resumed `201` → `completed` | `0` |

## F. Quick Start

```bash
git clone <repo-url> && cd TaskFlow
cp .env.example .env
docker-compose up -d --build
```

- **Dashboard**: `http://localhost:8501`
- **API (Nginx)**: `http://localhost:8000`
- **Swagger Docs**: `http://localhost:8000/docs`

```bash
# Submit a sample job
curl -s -X POST http://localhost:8000/api/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{"task_type":"generate_report","payload":{"report_id":101,"duration":0.5},"priority":5}'

# Scale API and worker replicas independently
docker-compose up -d --scale api=3 --scale worker=3

# Run automated tests
.venv/bin/pytest -q

# Run isolated benchmarks
PYTHONPATH=. .venv-bench/bin/python -m benchmarks.run_benchmarks --only worker
```

## G. Dashboard

The Streamlit infrastructure console (`monitoring/dashboard.py`) communicates exclusively with FastAPI via HTTP and provides five navigation sections:

1. **System Overview**: Live job counts, workers, API instances, 60s throughput, approx. p95 latency, capacity utilization, 15m completion chart, recent jobs, and architecture diagram.
2. **Task Processing**: Paginated job list, single-job inspector, bounded ready/delayed/retry previews, live worker heartbeats, and capacity metrics.
3. **Fault Tolerance & Reliability**: Multi-attempt and retry counts, observed recoveries/repairs, mechanism summaries, and read-only DLQ table.
4. **Rate Limiting & API Traffic**: Shared application latency (`mean`, `p50`, `p95`), status distribution, Token Bucket and Sliding Window counters, and per-replica traffic distribution.
5. **Playground & Engineering**: Interactive job presets (`echo`, `generate_report`, `flaky_task`, `fail_task`, `slow_task`), idempotency replay/conflict checks, bounded Rate-Limiter bursts, architecture diagram, engineering matrix, and recorded Phase 8 benchmark results.

*(Note: Visual browser screenshot inspection was unavailable in this session because Chrome DevTools MCP was not loaded.)*

## H. API Examples

```bash
# 1. Submit immediate job -> 201 Created
curl -X POST http://localhost:8000/api/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{"task_type":"echo","payload":{"msg":"hello"}}'

# 2. Retrieve job status -> 200 OK
curl http://localhost:8000/api/v1/jobs/<job_id>/status

# 3. Delayed + high-priority submission (1 = highest) -> 201 Created
curl -X POST http://localhost:8000/api/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{"task_type":"generate_report","payload":{"report_id":7},"priority":1,"scheduled_at":"2030-01-01T00:00:00Z"}'

# 4. Idempotent replay -> 200 OK with Idempotency-Replayed: true (409 on payload conflict)
curl -i -X POST http://localhost:8000/api/v1/jobs \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: req-123" \
  -d '{"task_type":"echo","payload":{"msg":"hello"}}'
```

- **Rate-limited (`429`)**: Returns `Retry-After`, `Cache-Control: no-store`, and `X-RateLimit-*` headers.
- **Queue capacity full (`503`)**: Returns `{"code":"queue_full",...}` with `Retry-After` and `Cache-Control: no-store`.

## I. Reliability Guarantees and Limitations

- **At-least-once delivery**: TaskFlow guarantees at-least-once delivery, not exactly-once execution.
- **Fencing scope**: Monotonic fencing tokens protect PostgreSQL state transitions, not arbitrary external side effects.
- **Cross-database eventual consistency**: PostgreSQL–Redis inconsistencies from mid-flight failures are repaired asynchronously by reconciliation.
- **Cooperative timeouts**: `asyncio.timeout()` applies to cooperative async handlers, not blocking CPU-bound Python code.
- **Single shared PostgreSQL, Redis, and Nginx**: Local Docker Compose uses single nodes for PostgreSQL, Redis, and Nginx.
- **Redis state loss**: Losing Redis resets active rate-limit windows/buckets and telemetry histograms/counters (job records remain durable in PostgreSQL).
- **Admission-lock contention**: Serialized `SELECT ... FOR UPDATE` on `admission_control` bounds capacity accurately at the cost of write contention under heavy bursts.
- **Stream/DLQ retention**: Historical stream entries, `taskflow:jobs:dlq:published` markers, and `idempotency_key` rows are retained without automatic pruning.
- **Monitoring boundaries**: API `p50`/`p95` latencies are histogram approximations excluding `/health`, `/docs`, and `/api/v1/metrics`; heartbeats (`TTL=15s`) indicate observed liveness rather than guaranteed readiness.
- **Local scope**: Designed as a localhost engineering system, not a multi-tenant public portal.

## J. Technology Stack

- **API & Validation**: Python `3.12`/`3.13`, FastAPI, Uvicorn, Pydantic v2
- **Persistence & Migrations**: PostgreSQL `16`, SQLAlchemy `2.0` (asyncpg), Alembic
- **Queue, Scheduling & Rate Limiting**: Redis `7.4` (Streams, Sorted Sets, Lua scripting), `redis-py`
- **Load Balancing & UI**: Nginx `1.27.3-alpine`, Streamlit `1.44.1`, Altair, `httpx`
- **Testing, Benchmarking & CI**: Pytest, `pytest-asyncio`, Locust `2.32.6`, Docker Compose, GitHub Actions

## K. Testing and CI

- **Full test suite**: `.venv/bin/pytest -q` passed **106/106** tests after final Phase 8 correctness fixes.
- **GitHub Actions**: Configured in [.github/workflows/ci.yml](.github/workflows/ci.yml) with PostgreSQL 16 and Redis 7.4 service containers, Compose validation, Alembic migration check, and `pytest -q`. *(Remote GitHub Actions execution has not been run yet because changes have not been pushed remotely.)*
