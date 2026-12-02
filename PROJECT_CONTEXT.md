# TaskFlow — Project Context

## Overall Project Objective

Build **TaskFlow**, a distributed task processing engine with advanced API rate limiting, developed incrementally across 8 phases. Each phase must be fully functional and tested before moving to the next.

## Eight-Phase Development Roadmap

1. **Backend Foundation** *(Completed)*
2. **Redis Task Queue and Worker Engine** *(Completed)*
3. **Concurrency and Distributed Workers** *(Completed)*
4. **Priority and Delayed Job Scheduling** *(Completed)*
5. **Fault Tolerance and Recovery** *(Completed: 5A–5D)*
6. Advanced Distributed API Rate Limiting & Admission Control *(Completed)*
7. Monitoring Dashboard *(Completed)*
8. Final Testing, Benchmarking, CI and Deployment *(Completed)*

## Current Folder Structure

```text
TaskFlow/
├── app/
│   ├── __init__.py
│   ├── main.py
│   ├── api/ (__init__.py, jobs.py)
│   ├── core/ (__init__.py, config.py)
│   ├── db/ (__init__.py, session.py)
│   ├── models/ (__init__.py, job.py)
│   ├── schemas/ (__init__.py, job.py)
│   └── services/ (__init__.py, job_service.py, idempotency.py)
├── task_queue/
│   ├── __init__.py
│   ├── redis_client.py
│   ├── producer.py
│   └── dead_letter.py
├── scheduler/
│   ├── __init__.py
│   ├── scheduler.py
│   ├── scheduling_queue.py
│   └── reconciliation.py
├── workers/
│   └── ...
├── rate_limiter/
│   ├── __init__.py
│   ├── limiter.py
│   ├── middleware.py
│   ├── policies.py
│   └── scripts/
│       ├── token_bucket.lua
│       └── sliding_window.lua
├── migrations/
│   ├── env.py
│   ├── script.py.mako
│   └── versions/
│       ├── 0001_create_jobs_table.py
│       ├── 0002_add_scheduled_at_to_jobs.py
│       └── 0003_phase5_execution_safety_fields.py
├── tests/
│   ├── __init__.py
│   ├── conftest.py
│   ├── test_jobs.py
│   ├── test_worker_queue.py
│   ├── test_worker_concurrency.py
│   ├── test_scheduler.py
│   ├── test_execution_safety.py
│   ├── test_retry_policy.py
│   ├── test_fault_tolerance.py
│   ├── test_recovery.py
│   ├── test_reconciliation.py
│   ├── test_idempotency.py
│   └── test_rate_limiter.py
├── alembic.ini
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── .env.example
├── .gitignore
├── PROJECT_CONTEXT.md
└── README.md
```

## Phase 4 Implementation Details

- **Database Migration** (`migrations/versions/0002_add_scheduled_at_to_jobs.py`):
  - Added nullable, indexed `scheduled_at` (`TIMESTAMP WITH TIME ZONE`) to `jobs`.
  - `JobCreate` validates `scheduled_at` is timezone-aware and normalizes it to UTC; `JobCreateResponse`, `JobResponse`, and `JobStatusResponse` expose `scheduled_at`.
- **Redis Scheduling Keys & Data Representation** (`scheduler/scheduling_queue.py`):
  - `taskflow:scheduler:ready` (Sorted Set): score `-priority`, member `<16-digit-seq>:<job_id>`.
  - `taskflow:scheduler:delayed` (Sorted Set): score `ceil(scheduled_at * 1000)` in Unix ms, member `<job_id>`.
  - `taskflow:scheduler:sequence`: `INCR` counter for FIFO tie-breaking.
  - `taskflow:scheduler:membership` (Hash): `<job_id>` → JSON metadata (`location`, `priority`, `member`).
- **Duplicate Enqueue Protection & Atomic Lua Transfers**:
  - `ENQUEUE_LUA`: checks `HEXISTS` on `membership`, uses Redis `TIME` to route future jobs to `delayed` and immediate/past jobs to `ready`. Duplicate attempts return `"duplicate"` without mutating priority, timestamp, or FIFO position.
  - `PROMOTE_DELAYED_LUA`: promotes due jobs (`ZRANGEBYSCORE -inf now_ms LIMIT 0 batch_size`), inserting into `ready` and updating `membership` before `ZREM` from `delayed`.
  - `DISPATCH_READY_LUA`: reads `XINFO GROUPS` `lag` atomically; if unavailable/invalid returns `ERR_LAG`; otherwise dispatches up to `min(max(0, max_backlog - lag), batch_size)` items via `XADD` before `ZREM` from `ready` and `HDEL` from `membership`.
- **Scheduler Service** (`scheduler/scheduler.py`):
  - Independent async service running `promote_due_jobs` (draining all due batches) followed by `dispatch_ready_jobs`.
  - Suspends dispatch with rate-limited diagnostics if lag is unavailable, resuming automatically when lag recovers.
- **Worker Safeguard & Docker Compose**:
  - `workers/worker.py` adds a strict Redis server-time `scheduled_at <= redis_now` check during atomic `pending → running` acquisition, leaving unexpectedly early messages unacknowledged.
  - `docker-compose.yml` adds `scheduler` (`taskflow_scheduler`), and gives `api` a healthcheck so `api` runs `alembic upgrade head` once before `scheduler` and `worker` start.

## Verification Results (Phase 4)

- **Pytest**: `.venv/bin/pytest -q` passed **35/35 tests in 7.07s**.
- **Docker Compose Experiments**:
  - **Exp A**: Priority order `[1, 5, 10, 3, 8]` dispatched as `[10, 8, 5, 3, 1]`.
  - **Exp B**: Equal-priority jobs dispatched in exact FIFO order.
  - **Exp C**: Immediate job completed while future jobs waited until `scheduled_at` and persisted results.
  - **Exp D**: 4 concurrent duplicate enqueues returned `duplicate`, `ready_count=1`; job completed after scheduler/worker restart.
  - **Exp E** (3 workers × concurrency 3, 18 × 0.5s jobs):
    - `backlog=3`: `18/18` in `1.420s` (`12.68 jobs/s`, `max_lag=3`, `max_concurrent=9`).
    - `backlog=9`: `18/18` in `1.219s` (`14.76 jobs/s`, `max_lag=9`, `max_concurrent=9`).
  - **Exp F**: Unavailable lag suspended dispatch (`dispatched=0`, `ready=1`) and resumed automatically (`dispatched=1`, `ready=0`) on recovery.

## Known Limitations

- Priority scheduling applies only to jobs in `ready`; no priority aging or preemption.
- Duplicate protection applies only while queued in `ready`/`delayed`.
- Retries, DLQ, worker crash recovery, execution timeouts, and PostgreSQL–Redis reconciliation remain deferred to Phase 5.

## Phase 5A Implementation Details (Execution Safety Foundation)

- **Database Migration** (`migrations/versions/0003_phase5_execution_safety_fields.py`):
  - Added `attempt_count` (0), `max_attempts` (3), `execution_timeout_seconds` (30), `next_attempt_at`, `lease_owner`, `lease_expires_at`, `fencing_token` (0), `delivery_generation` (0), `idempotency_key` (unique), `request_fingerprint`, `last_error`, and `dead_lettered_at`, with check constraints and reconciliation/recovery indexes (`ix_jobs_status_created_at`, `ix_jobs_status_lease_expires_at`, `ix_jobs_status_sched_next`).
- **Generation-Aware Scheduling & Dispatch Markers** (`scheduler/scheduling_queue.py`):
  - Logical delivery identity: `<job_id>:<delivery_generation>` (default generation `0`, legacy messages without generation treated as `0`).
  - Ready member: `<16-digit-seq>:<job_id>:<generation>`; Delayed member: `<job_id>:<generation>`; Membership field: `<job_id>:<generation>`.
  - `taskflow:scheduler:dispatched` Hash records `{"stream_id", "job_id", "delivery_generation", "dispatched_ms"}` atomically inside `DISPATCH_READY_LUA`, preventing duplicate stream dispatch for the same generation; cleared by the worker only after safe final DB commit + `XACK`.
- **Leases, Heartbeats, and Fencing** (`workers/worker.py`, `app/core/config.py`):
  - `WORKER_LEASE_SECONDS=15`, `WORKER_HEARTBEAT_SECONDS=5` (validated `heartbeat * 2 <= lease`).
  - Atomic `pending → running` acquisition checks `delivery_generation`, `attempt_count < max_attempts`, strict Redis-time `scheduled_at`/`next_attempt_at` eligibility, increments `attempt_count` and `fencing_token`, and sets `lease_owner` + `lease_expires_at` using PostgreSQL `clock_timestamp()`.
  - Async heartbeat loop renews unexpired leases via short-lived sessions; ownership loss cancels task execution without persisting stale results or acknowledging Redis.
  - Fenced finalization updates `result`/`error` and clears lease fields only if `status == running`, `delivery_generation`, `lease_owner`, `fencing_token`, and `lease_expires_at > clock_timestamp()` all match.
- **Verification (5A)**:
  - `.venv/bin/pytest -q`: **42/42 tests passed in 10.92s** (35 Phase 1–4 + 7 Phase 5A tests).
  - Docker smoke test: `api`, `scheduler`, `worker` rebuilt; migration `0003` applied; `/health` healthy; job `efc1ef64-82fe-4f26-b5a7-0f883291c4eb` completed.

## Phase 5B Implementation Details (Retries, Timeouts, and DLQ)

- **Retry Policy** (`workers/retry_policy.py`):
  - Capped exponential backoff with Full Jitter: `random.uniform(0, min(cap, base * 2**(min(n-1, 60))))` (`RETRY_BASE_DELAY_SECONDS=2`, `RETRY_MAX_DELAY_SECONDS=60`, `DEFAULT_MAX_ATTEMPTS=3`, `DEFAULT_EXECUTION_TIMEOUT_SECONDS=30`).
  - Explicit classification: `TransientTaskError` / `ExecutionTimeoutError` (retryable) vs `PermanentTaskError` / `InvalidPayloadError` / `UnsupportedTaskError` (non-retryable).
- **Cooperative Execution Timeouts** (`workers/worker.py`, `workers/tasks.py`):
  - `asyncio.timeout(execution_timeout_seconds)` wraps only task execution (outside heartbeat and DB operations), preserving lease renewal and distinguishing timeout from shutdown and ownership-loss cancellation.
  - Added `flaky_task` and `slow_task` handlers; `fail_task` raises `PermanentTaskError`.
- **Generation-Aware Retry & DLQ** (`task_queue/dead_letter.py`, `app/api/jobs.py`, `app/schemas/job.py`):
  - On retryable failure with attempts remaining, fenced DB update sets `status=pending`, `last_error`, `next_attempt_at` (via Redis server time), increments `delivery_generation`, clears lease, commits, enqueues new generation at `max(scheduled_at, next_attempt_at)`, and acknowledges old message only after replacement scheduling succeeds.
  - On terminal failure, fenced DB update sets `status=failed`, publishes idempotently via Lua (`PUBLISH_DLQ_LUA`) to `taskflow:jobs:dlq` tracked by `taskflow:jobs:dlq:published` (`<job_id>:<delivery_generation>`), sets `dead_lettered_at`, and acknowledges only after confirmation.
  - Added `max_attempts` and `execution_timeout_seconds` to `JobCreate`, exposed retry/DLQ fields in `JobResponse`/`JobStatusResponse`, and added `GET /api/v1/jobs/dlq`.
- **Verification (5B)**:
  - `.venv/bin/pytest -q`: **64/64 tests passed in 12.72s**.
  - Docker verification: `flaky_task` recovered (`attempts=2`), `fail_task` terminal + DLQ (`attempts=1`, `dlq_at=True`), `slow_task` timed out + retried (`attempts=2`, `dlq_at=True`), `GET /api/v1/jobs/dlq` returned `total=4`.

## Phase 5C Implementation Details (Crash Recovery and Reconciliation)

- **Shared Expired-Lease Recovery & Atomic Cleanup** (`workers/recovery.py`):
  - `recover_expired_lease()` executes an atomic conditional SQL transition matching `id`, `status=running`, `delivery_generation`, `lease_owner`, `fencing_token`, and expired `lease_expires_at <= clock_timestamp()`. Retries reuse Full Jitter backoff without incrementing `attempt_count`; exhausted jobs transition to `failed` + idempotent DLQ.
  - `ack_and_cleanup_marker()` atomically runs `XACK` and deletes `taskflow:scheduler:dispatched` only when `stream_id` matches the resolved message ID (never using `XACKDEL`).
- **Abandoned Message Reclamation** (`workers/worker.py`):
  - `Worker.reclaim_once()` periodically runs bounded `XAUTOCLAIM` (`WORKER_RECOVERY_INTERVAL_SECONDS=2`, `WORKER_RECOVERY_MIN_IDLE_MS=15000`, `WORKER_RECOVERY_BATCH_SIZE=20`), respecting free concurrency slots, advancing the cursor across empty/deleted-entry responses, and routing claimed messages through authoritative PostgreSQL state checks (never invalidating valid renewed leases).
- **Bounded Keyset Reconciliation** (`scheduler/reconciliation.py`, `scheduler/scheduler.py`):
  - `Reconciler.reconcile_once()` runs periodically (`RECONCILIATION_INTERVAL_SECONDS=5`, `RECONCILIATION_BATCH_SIZE=100`) with persistent `(created_at, id)` keyset cursors across pending delivery-path validation (including numeric stream ID + `XPENDING` liveliness checks vs `last-delivered-id`), expired-lease recovery, and Phase 5B+ DLQ repair.
  - Recovers historical Phase 1 pending jobs safely; legacy lease-less running jobs are only recovered when explicitly enabled (`recover_legacy_leaseless`).
- **Verification (5C)**:
  - `.venv/bin/pytest -q`: **76/76 tests passed in 14.74s** (64 Phase 1–5B + 12 Phase 5C tests).
  - Docker verification (`lease=4s`, `heartbeat=1s`): killed executing worker (`9ed4cf519e9b`), job `f5b9ca3f` recovered (`completed`, `attempt_count=2`, `delivery_generation=1`); healthy `5.5s` job completed without false retry (`attempt_count=1`, `delivery_generation=0`); unqueued DB-inserted job `633bde6c` reconciled and completed.

## Phase 5D Implementation Details (API Idempotency and Final Integration)

- **Idempotency-Key & Canonical Fingerprinting** (`app/services/idempotency.py`, `app/api/jobs.py`):
  - Validates optional `Idempotency-Key` header (case-sensitive, <= 255 chars, no whitespace/control chars, rejects duplicate headers with `422`).
  - SHA-256 over canonical JSON (`sort_keys=True`, `separators=(",", ":")`, `allow_nan=False`) covering `task_type`, `payload`, `priority`, UTC-normalized `scheduled_at`, `max_attempts`, and `execution_timeout_seconds`.
- **Atomic Insertion & Replay Repair** (`app/services/job_service.py`):
  - Uses PostgreSQL `INSERT ... ON CONFLICT (idempotency_key) DO NOTHING RETURNING id` followed by `SELECT` under `READ COMMITTED`.
  - Returns `201` (new), `200` + `Idempotency-Replayed: true` (equivalent replay, resolving omitted defaults against existing job defaults if server defaults changed), `409` (fingerprint conflict), `422` (invalid header/non-finite floats), `503` with `job_id` (DB committed, Redis unconfirmed).
  - Pending replays validate/repair the authoritative `delivery_generation` via `Reconciler.has_valid_delivery_path()`; running/terminal replays never re-enqueue.
- **Verification (5D)**:
  - `.venv/bin/pytest -q`: **82/82 tests passed in 15.43s**.
  - Docker verification: 5 concurrent identical `Idempotency-Key` requests returned `[200, 200, 200, 200, 201]` with 1 job ID (`attempt_count=1`), conflict returned `409`, completed replay returned `200` (`Idempotency-Replayed: true`), and unkeyed request returned `201` with a distinct ID.

## Phase 6A Implementation Details (Core Distributed API Rate Limiter)

- **Algorithms (`rate_limiter/scripts/token_bucket.lua`, `rate_limiter/scripts/sliding_window.lua`, `rate_limiter/limiter.py`)**:
  - **Token Bucket (default)**: Fixed-point integer arithmetic (`1 token = 1,000,000` units), Redis `TIME` in microseconds, capped elapsed time, conservative backward-clock handling, `string.format("%.0f", ...)` exact serialization, upward-rounded `Retry-After`, and safe refill-time-based `EXPIRE`.
  - **Sliding Window Log**: Redis Sorted Set scored by microsecond `TIME` with server-generated `<now_us>:<seq>` members, pruning `<= now - W`, oldest-entry `Retry-After`, and safe TTL.
  - Bounded Redis metrics hash `taskflow:ratelimit:metrics` (`allowed_total`, `rejected_total`, per-algorithm counters).
- **Policies & Client Identification (`rate_limiter/policies.py`, `app/core/config.py`)**:
  - Validated `RATE_LIMIT_*` env settings + `RATE_LIMIT_API_KEYS_JSON` per-key policy overrides.
  - `X-API-Key` hashed via SHA-256 (`key:<sha256>`) for Redis keys; anonymous traffic shares `anonymous`; unknown keys return `401`, malformed/duplicate keys return `422`.
- **Middleware (`rate_limiter/middleware.py`, `app/main.py`)**:
  - Pure ASGI middleware protecting `/api/v1/` (excluding `/health`, `/docs`, `/redoc`, `/openapi.json`, `OPTIONS`).
  - Returns `429` (`Retry-After`, `Cache-Control: no-store`, `X-RateLimit-*`) when exceeded, and `503` fail-closed on Redis timeout/error.
- **Verification (6A)**:
  - `.venv/bin/pytest -q`: **89/89 tests passed in 18.38s** (82 existing + 7 Phase 6A tests).
  - Docker HTTP verification: Token Bucket (`capacity=3, refill=2/s`) returned `[201,201,201,429,429,429]` (`jobs_created=3`) and refilled after `0.6s`; Sliding Window (`limit=3, window=2s`) returned `[200,200,200,429,429,429]` and admitted after `2.1s`; idempotent replay consumed quota (`rem1=1 -> rem2=0`) with `jobs_created=1`.

## Phase 6B Implementation Details (Distributed API Scaling and Queue Capacity)

- **Distributed API & Load Balancing**:
  - `docker-compose.yml`: Removed fixed `container_name` and host `ports` on `api` to support `--scale api=N`; added one-shot `migrate` service (`alembic upgrade head`, `restart: "no"`) gated by `db: service_healthy`, with `api`, `scheduler`, and `worker` depending on `migrate: service_completed_successfully`.
  - `nginx/nginx.conf`: Nginx `1.27.3-alpine` Round Robin reverse proxy on `127.0.0.1:8000:8000` with `resolver 127.0.0.11 valid=5s ipv6=off`, `zone taskflow_api 64k`, `server api:8000 resolve`, `proxy_next_upstream off`, and `proxy_cache off`, preserving `X-API-Key` and `Idempotency-Key`.
  - `app/main.py`: `InstanceHeaderMiddleware` sets `X-Instance-ID` (`<hostname>-<pid>`) on all HTTP responses.
- **Atomic Maximum Queue Capacity & Admission Control**:
  - `app/models/job.py` & `migrations/versions/0004_add_admission_control_table.py`: Added singleton `AdmissionControl` row (`id=1`).
  - `app/services/admission_control.py`: Implemented `admit_new_job()`, `get_queue_capacity_snapshot()`, `QueueFullError`, and `AdmissionTimeoutError`. Uses a fast-path idempotency check, then `SET LOCAL lock_timeout` (`ADMISSION_LOCK_TIMEOUT_MS`), `SELECT ... FOR UPDATE` on `admission_control.id=1`, inside-lock idempotency recheck (`db.expunge(existing)` before `db.rollback()`), authoritative count of `pending` + `running` jobs against `MAX_OUTSTANDING_JOBS`, and atomic insert/commit.
  - `app/api/jobs.py` & `app/services/job_service.py`: Returns HTTP `503` (`code="queue_full"`, `Retry-After`, `Cache-Control: no-store`) when full, and `503` (`code="admission_unavailable"`) on lock timeout; idempotency replays (`200`) and conflicts (`409`) bypass capacity consumption. Rate limiting executes before admission control.
- **Phase 6A Edge Cases Verified**:
  - Sliding Window `seq` key inherits `EXPIRE` TTL via Lua (`window_seconds + 5`).
  - `redis-py` 5.2.1 `Redis.from_url(...)` defaults to `retry=None`, `retry_on_timeout=None`, `retry_on_error=None`, preventing automatic retries on uncertain Lua executions.
- **Verification**:
  - `96/96` pytest tests pass (`20.84s`), including `tests/test_admission_control.py` (7 tests) and `tests/test_idempotency.py` (6 tests).
  - Real distributed Docker Experiments A–E passed across `--scale api=3` behind Nginx.

## Phase 7 Implementation Details (Monitoring Dashboard & Telemetry)

- **Backend Telemetry & Metrics API**:
  - `monitoring/telemetry.py`: Best-effort, timeout-bounded (`0.25s`) Redis telemetry: Sorted Set service heartbeats (`api`, `worker`, `scheduler` using Redis server `TIME`, `MONITORING_HEARTBEAT_INTERVAL_SECONDS=5`, `MONITORING_HEARTBEAT_TTL_SECONDS=15`), `ApiLatencyMiddleware` recording shared status codes, expiring per-instance counts, and fixed latency histogram buckets (`5..5000ms` + overflow) excluding `/health`, `/docs`, and `/api/v1/metrics`, plus confirmed reliability recovery/repair counters.
  - `app/services/metrics_service.py` & `app/api/metrics.py`: Added `GET /api/v1/metrics`, `GET /api/v1/metrics/queues/preview` (bounded top-20 ready/delayed/retry preview), and `GET /api/v1/metrics/jobs/{job_id}` (read-only execution diagnostics without exposing `idempotency_key` or `request_fingerprint`).
  - Integrated heartbeats and recovery/outcome counters in `app/main.py`, `app/api/jobs.py`, `workers/worker.py`, `scheduler/scheduler.py`, and `scheduler/reconciliation.py`.
- **Streamlit Dashboard & Compose Integration**:
  - `monitoring/api_client.py`, `monitoring/dashboard.py`, `monitoring/.streamlit/config.toml`, `monitoring/Dockerfile`, `monitoring/requirements.txt`: Separate Streamlit `1.44.1` console on `:8501` with matte dark palette (`#181818` / `#222222` / `#B5A48B`), fragment-based auto-refresh (`5s`/`10s`/`30s`), `Retry-After` polling guard, and 5 sections (`System Overview`, `Task Processing`, `Fault Tolerance & Reliability`, `Rate Limiting & API Traffic`, `Playground & Engineering`).
- **Verification**:
  - `.venv/bin/pytest -q`: **103/103 tests passed in 20.97s** (96 existing + 7 in `tests/test_monitoring.py`).
  - Docker Compose (`--scale api=2 --scale worker=2`): `:8501` served `200`; `/api/v1/metrics` reflected 2 APIs, 2 workers, 1 scheduler, completed/delayed/retried/DLQ jobs, and worker heartbeat expiration after stopping `taskflow-worker-2`. Browser screenshot inspection was unavailable (`chrome_devtools` MCP not loaded).

## Phase 8 Implementation Details (Final Testing, Benchmarking, CI and Deployment)

- **Correctness & Stabilization**:
  - `tests/test_scheduler.py`: Stabilized `test_delayed_job_promotion_and_priority_selection` by anchoring `short_future` to authoritative Redis server `TIME` and polling Redis server `TIME` deterministically (5/5 consecutive passes).
  - `app/services/metrics_service.py`: Fixed `taskflow:ratelimit:metrics` hash field names (`allowed_total`, `rejected_total`, `token_bucket_allowed`, `token_bucket_rejected`, `sliding_window_allowed`, `sliding_window_rejected`) to match `token_bucket.lua` and `sliding_window.lua`.
  - `tests/test_phase8_correctness.py`: Added targeted regression tests for Sliding Window sequence TTL under backward clock movement, no retry on uncertain Redis Lua timeouts (fail-closed `503`), and `NOSCRIPT` fallback.
- **CI & Isolated Benchmarking**:
  - `.github/workflows/ci.yml`: Added GitHub Actions CI with PostgreSQL 16, Redis 7.4, `docker compose config -q`, `alembic upgrade head`, and `pytest -q`.
  - `benchmarks/`: Added `docker-compose.bench.yml`, `requirements.txt`, `locustfile.py`, `worker_scaling.py`, `rate_limiter_benchmark.py`, `fault_recovery.py`, `run_benchmarks.py`, and `results/summary.md` + raw CSV/JSON artifacts.
- **Verification**:
  - Isolated Phase 8 benchmarks executed on Apple M1 (8 cores, 8 GB RAM): API scaling (`1..3` replicas), worker concurrency (`2.79x`) and horizontal scaling (`2.29x`), Redis Lua rate-limiter ops (`11k–14k` dec/s), crash recovery (`18/18` completed, `21.04s` kill-to-all-terminal after `docker kill`), Redis outage (`503` fail-closed, `0` leaked jobs), stress/spike (`13,163` total responses in `test_stop` metadata; `12,893` in 20s CSV), and 5-minute endurance (`22,417 / 22,419` accepted requests, `p95=41ms`, `p99=410ms`).
  - Final local deployment verified (`:8000/health`, `:8000/docs`, `:8501`). Remote GitHub Actions and Chrome DevTools visual inspection remain unverified in this environment.
