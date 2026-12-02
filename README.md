# TaskFlow

TaskFlow is a distributed task processing engine with advanced API rate limiting. Phases 1–5 deliver the FastAPI backend, PostgreSQL persistence, Redis Streams delivery, concurrent/distributed workers, priority and delayed scheduling, and full Phase 5 fault tolerance (execution leases, fencing, retries with Full Jitter, cooperative timeouts, idempotent DLQ, `XAUTOCLAIM` crash recovery, PostgreSQL–Redis reconciliation, and API idempotency).

## Architecture

```text
Client (Idempotency-Key) → FastAPI → PostgreSQL (pending + SHA-256 fingerprint)
                                            │
                                            ▼
                         Redis Sorted Sets (ready / delayed)
                                            │
                                  Scheduler + Reconciler (Lua)
                                            │
                               Redis Streams (taskflow:jobs)
                                            │
                   Concurrent Workers (XREADGROUP + XAUTOCLAIM + Leases)
                                            │
                       PostgreSQL (completed / failed) + DLQ (taskflow:jobs:dlq)
```

## Phase 5 Fault Tolerance & Safety Mechanisms

- **Execution Leases & Heartbeat Renewal**: Workers acquire jobs with a PostgreSQL `clock_timestamp()`-based lease (`WORKER_LEASE_SECONDS=15`) and renew it periodically (`WORKER_HEARTBEAT_SECONDS=5`). Ownership loss cancels task execution without persisting stale results.
- **Fencing Tokens & Delivery Generations**: Every acquisition increments `fencing_token` and every retry increments `delivery_generation`. All execution-owned updates conditionally match `(id, status=running, delivery_generation, lease_owner, fencing_token, lease_expires_at > clock_timestamp())`.
- **Retries with Full Jitter**: Transient failures and timeouts retry up to `max_attempts` (default `3`) using capped exponential backoff with Full Jitter: `random.uniform(0, min(RETRY_MAX_DELAY_SECONDS, RETRY_BASE_DELAY_SECONDS * 2**(attempt-1)))`.
- **Cooperative Execution Timeouts**: `asyncio.timeout(execution_timeout_seconds)` (default `30s`) wraps task handlers outside DB/heartbeat operations.
- **Idempotent DLQ (`taskflow:jobs:dlq`)**: Terminal failures are published once per `<job_id>:<delivery_generation>` via Redis Lua (`taskflow:jobs:dlq:published`) and exposed via `GET /api/v1/jobs/dlq`.
- **Crash Recovery & Reconciliation**:
  - Workers run periodic bounded `XAUTOCLAIM` (`WORKER_RECOVERY_INTERVAL_SECONDS=2`, `WORKER_RECOVERY_MIN_IDLE_MS=15000`) respecting free concurrency slots and never invalidating valid leases.
  - The scheduler runs keyset-paginated PostgreSQL–Redis reconciliation (`RECONCILIATION_INTERVAL_SECONDS=5`, `RECONCILIATION_BATCH_SIZE=100`) to repair missing initial/retry/DLQ publications and recover expired leases.
- **Safe Acknowledgement Rules**: Messages are acknowledged (`XACK`) and matching dispatch markers (`taskflow:scheduler:dispatched`) are cleaned atomically via Lua only after durable DB commits (success, replacement retry scheduling, or confirmed DLQ publication).
- **API Idempotency (`Idempotency-Key`)**:
  - `POST /api/v1/jobs` accepts an optional case-sensitive `Idempotency-Key` header (max 255 chars, no whitespace/control chars, no duplicate headers).
  - Canonical SHA-256 fingerprinting covers `task_type`, `payload`, `priority`, normalized UTC `scheduled_at`, `max_attempts`, and `execution_timeout_seconds`.
  - Uses PostgreSQL `INSERT ... ON CONFLICT (idempotency_key) DO NOTHING RETURNING id` followed by `SELECT` under `READ COMMITTED`.
  - Response contract: `201` (new job), `200` + `Idempotency-Replayed: true` (equivalent replay, repairing missing pending delivery if needed), `409` (conflicting reuse), `422` (invalid header/payload), `503` with `job_id` (DB committed, Redis scheduling failed).

## Job Submission Examples

Idempotent job submission:

```bash
curl -i -X POST http://localhost:8000/api/v1/jobs \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: report-101-v1" \
  -d '{
    "task_type": "generate_report",
    "payload": {"report_id": 101},
    "priority": 10,
    "max_attempts": 3,
    "execution_timeout_seconds": 30
  }'
```

Inspect DLQ jobs:

```bash
curl "http://localhost:8000/api/v1/jobs/dlq?limit=20&offset=0"
```

## Docker Compose & Diagnostics

```bash
docker-compose up -d --build
docker-compose up -d --scale worker=3
docker-compose ps
docker exec taskflow_redis redis-cli XINFO GROUPS taskflow:jobs
docker exec taskflow_redis redis-cli XPENDING taskflow:jobs taskflow:workers
docker exec taskflow_redis redis-cli XRANGE taskflow:jobs:dlq - +
```

## Verification Summary

- **Pytest**: `.venv/bin/pytest -q` passed **103/103 tests in 20.97s** across all Phases 1–7.
- **Preliminary Concurrency & Backlog Experiments** *(not comprehensive benchmarks)*:
  - Phase 3 (6 × 0.5s): 1 worker `concurrency=1` → `3.294s` (`max_concurrent=1`); `concurrency=3` → `1.235s` (`max_concurrent=3`); 3 workers × `concurrency=3` (18 jobs) → `1.272s` (`max_concurrent=9`).
  - Phase 4 (3 workers × `concurrency=3`, 18 × 0.5s): `backlog=3` → `1.420s` (`12.68 jobs/s`); `backlog=9` → `1.219s` (`14.76 jobs/s`).
- **Phase 5 Docker Verification**:
  - 5C: Forced worker kill (`docker kill`) recovered expired lease (`completed`, `attempt_count=2`, `delivery_generation=1`); healthy `5.5s` job > `4s` lease completed without false retry (`attempt_count=1`); unqueued DB job reconciled and completed.
  - 5D: 5 concurrent identical requests with `Idempotency-Key` returned `[201, 200, 200, 200, 200]` with 1 unique job ID (`attempt_count=1`); conflicting reuse returned `409`; replay returned `200` + `Idempotency-Replayed: true`.
- **Phase 6B Distributed Docker Verification (`--scale api=3` behind Nginx)**:
  - **Exp A (Load Balancing & Scaling)**: Round Robin across 3 unique `X-Instance-ID`s on `/health` and `/api/v1/jobs`, `/docs` returned `200`, scaling `api=2` then `api=3` converged after DNS refresh with zero 5xx errors.
  - **Exp B (Shared Token Bucket)**: `capacity=5, refill_per_second=1` across 3 replicas: 10 concurrent requests → `5 × 201`, `5 × 429` (`Retry-After: 1`) across all 3 replicas; `201` after `2.2s` refill.
  - **Exp C (Shared Sliding Window Log)**: `window_limit=4, window_seconds=3` across 3 replicas: 8 concurrent requests → `4 × 201`, `4 × 429` (`Retry-After: 3`) across all 3 replicas; 4 × `201` after `3.5s` window expiry.
  - **Exp D (Atomic Queue Capacity)**: With `worker` stopped and `MAX_OUTSTANDING_JOBS=3`, 6 concurrent submissions across 3 replicas → `3 × 201`, `3 × 503` (`code=queue_full`, `Retry-After: 2`, `Cache-Control: no-store`); resumed admitting `201` after `worker` drained queue.
  - **Exp E (Idempotency at Full Capacity)**: While at `3/3` capacity, equivalent `Idempotency-Key` replay returned `200` (`Idempotency-Replayed: true`) and conflicting reuse returned `409`.

## Known Limitations

- **At-least-once delivery**: TaskFlow provides at-least-once delivery, not exactly-once execution; fencing protects PostgreSQL state, not arbitrary external side effects.
- **Eventual consistency**: PostgreSQL–Redis inconsistencies from mid-flight failures are repaired asynchronously by reconciliation.
- **Cooperative timeouts**: `asyncio.timeout()` applies to cooperative async handlers, not blocking/CPU-bound Python code.
- **Retention**: Historical stream entries, `taskflow:jobs:dlq:published` markers, and `idempotency_key` reservations are retained without automatic trimming/expiration.
- **Phase 6B Trade-offs**:
  - *Admission serialization*: `SELECT ... FOR UPDATE` on the singleton `admission_control` row serializes new job admissions across API replicas; under heavy submission bursts, requests wait up to `ADMISSION_LOCK_TIMEOUT_MS`.
  - *Non-O(1) capacity check*: Counting `pending` and `running` rows inside the admission transaction is authoritative (self-healing with reconciliation/worker updates) rather than an O(1) cached counter.
  - *Single infrastructure nodes & Redis rate-limit state*: PostgreSQL, Redis, and Nginx remain single containers in local Compose; Redis rate-limit state loss resets active windows/buckets.
  - *DNS convergence*: Nginx resolves `api:8000` with `valid=5s`, so scaling replicas down/up may take up to ~5s to converge.

## Testing

```bash
.venv/bin/pytest -q
```

## Rate Limiting & Admission Control (Phase 6)

Protected `/api/v1/` routes enforce distributed Redis rate limiting (fail-closed `503` on Redis failure; `429` with `Retry-After`, `Cache-Control: no-store`, and `X-RateLimit-*` headers when exceeded) before database admission control.

New job submissions (`POST /api/v1/jobs`) enforce atomic maximum outstanding-job capacity (`pending` + `running` < `MAX_OUTSTANDING_JOBS`), returning `503` (`code="queue_full"`, `Retry-After`, `Cache-Control: no-store`) when full. Idempotency replays (`200`) and conflicts (`409`) are resolved without consuming new capacity.

```bash
docker-compose up -d --build --scale api=3
```

```env
RATE_LIMIT_ENABLED=true
RATE_LIMIT_DEFAULT_ALGORITHM=token_bucket
RATE_LIMIT_BUCKET_CAPACITY=30
RATE_LIMIT_REFILL_PER_SECOND=10
RATE_LIMIT_WINDOW_LIMIT=100
RATE_LIMIT_WINDOW_SECONDS=60
RATE_LIMIT_REDIS_TIMEOUT_MS=500
RATE_LIMIT_API_KEYS_JSON={"demo-key":{"algorithm":"sliding_window","window_limit":20,"window_seconds":60}}
MAX_OUTSTANDING_JOBS=1000
QUEUE_FULL_RETRY_AFTER_SECONDS=2
ADMISSION_LOCK_TIMEOUT_MS=2000
```

*(Changing algorithm or policy versions may reset limiter state; all API instances must share consistent policy configuration.)*

## Monitoring Dashboard (Phase 7)

TaskFlow includes a Streamlit infrastructure console (`monitoring/dashboard.py`) communicating exclusively with FastAPI over HTTP (`http://nginx:8000` inside Compose):

- **Dashboard**: `http://localhost:8501`
- **API (Nginx)**: `http://localhost:8000`
- **Swagger Docs**: `http://localhost:8000/docs`

```bash
docker-compose up -d --build
```

### Navigation Sections

1. **System Overview**: Live job counts, workers, API replicas, 60s throughput, approx. p95 latency, capacity utilization, 15-minute completion series, recent activity, and architecture diagram.
2. **Task Processing**: Paginated job management, single-job inspector, bounded ready/delayed/retry queue previews, live worker heartbeats, and transactional capacity monitoring.
3. **Fault Tolerance & Reliability**: Multi-attempt counts, pending retries, observed expired-lease recoveries and reconciliation repairs, mechanism summaries, and read-only DLQ table.
4. **Rate Limiting & API Traffic**: Shared application latency (`mean`, approximate `p50`/`p95` from histogram buckets), status distribution, Token Bucket and Sliding Window Log counters, and per-replica request distribution.
5. **Playground & Engineering**: Interactive job presets (`echo`, `generate_report`, `flaky_task`, `fail_task`, `slow_task`), idempotency replay/conflict checks, bounded Rate-Limiter burst demonstrations (`<= 20` requests, `<= 10` concurrent), detailed architecture diagram, engineering matrix, and previously verified experiment results.

### Telemetry & Limitations

- Metrics are observational: Redis telemetry (latency histograms, rate-limit counters, recovery counters) resets if Redis state is cleared, and pre-instrumentation history is unavailable.
- Service liveness is heartbeat-based (`MONITORING_HEARTBEAT_INTERVAL_SECONDS=5`, `MONITORING_HEARTBEAT_TTL_SECONDS=15`) and indicates observed liveness rather than guaranteed readiness.
- API `p50`/`p95` latencies are approximate values interpolated from combined Redis histogram buckets (`5..5000ms` + overflow) excluding `/health`, `/docs`, and `/api/v1/metrics`.
- Phase 7 Docker verification (`--scale api=2 --scale worker=2`): `dashboard` returned `200` on `:8501`; `/api/v1/metrics` reported `2` live APIs, `2` live workers, `1` scheduler, `completed=134`, `failed=6`, `dlq_confirmed=4`, `mean=32.89ms`, `p95=95.0ms`; stopping `taskflow-worker-2` expired its heartbeat after the 15s TTL (`1` live worker remaining). Browser screenshot inspection was unavailable in this environment (no `chrome_devtools` MCP loaded).
