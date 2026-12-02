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

- **Pytest**: `.venv/bin/pytest -q` passed **82/82 tests in 15.43s** across all Phases 1–5D.
- **Preliminary Concurrency & Backlog Experiments** *(not comprehensive benchmarks)*:
  - Phase 3 (6 × 0.5s): 1 worker `concurrency=1` → `3.294s` (`max_concurrent=1`); `concurrency=3` → `1.235s` (`max_concurrent=3`); 3 workers × `concurrency=3` (18 jobs) → `1.272s` (`max_concurrent=9`).
  - Phase 4 (3 workers × `concurrency=3`, 18 × 0.5s): `backlog=3` → `1.420s` (`12.68 jobs/s`); `backlog=9` → `1.219s` (`14.76 jobs/s`).
- **Phase 5 Docker Verification**:
  - 5C: Forced worker kill (`docker kill`) recovered expired lease (`completed`, `attempt_count=2`, `delivery_generation=1`); healthy `5.5s` job > `4s` lease completed without false retry (`attempt_count=1`); unqueued DB job reconciled and completed.
  - 5D: 5 concurrent identical requests with `Idempotency-Key` returned `[201, 200, 200, 200, 200]` with 1 unique job ID (`attempt_count=1`); conflicting reuse returned `409`; replay returned `200` + `Idempotency-Replayed: true`.

## Known Limitations

- **At-least-once delivery**: TaskFlow provides at-least-once delivery, not exactly-once execution; fencing protects PostgreSQL state, not arbitrary external side effects.
- **Eventual consistency**: PostgreSQL–Redis inconsistencies from mid-flight failures are repaired asynchronously by reconciliation.
- **Cooperative timeouts**: `asyncio.timeout()` applies to cooperative async handlers, not blocking/CPU-bound Python code.
- **Retention**: Historical stream entries, `taskflow:jobs:dlq:published` markers, and `idempotency_key` reservations are retained without automatic trimming/expiration.

## Testing

```bash
.venv/bin/pytest -q
```

## Rate Limiting Configuration (Phase 6A)

Protected `/api/v1/` routes enforce distributed Redis rate limiting (fail-closed `503` on Redis failure; `429` with `Retry-After`, `Cache-Control: no-store`, and `X-RateLimit-*` headers when exceeded):

```env
RATE_LIMIT_ENABLED=true
RATE_LIMIT_DEFAULT_ALGORITHM=token_bucket
RATE_LIMIT_BUCKET_CAPACITY=30
RATE_LIMIT_REFILL_PER_SECOND=10
RATE_LIMIT_WINDOW_LIMIT=100
RATE_LIMIT_WINDOW_SECONDS=60
RATE_LIMIT_REDIS_TIMEOUT_MS=500
RATE_LIMIT_API_KEYS_JSON={"demo-key":{"algorithm":"sliding_window","window_limit":20,"window_seconds":60}}
```

*(Changing algorithm or policy versions may reset limiter state; all API instances must share consistent policy configuration.)*
