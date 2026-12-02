# TaskFlow — Project Context

## Overall Project Objective

Build **TaskFlow**, a distributed task processing engine with advanced API rate limiting, developed incrementally across 8 phases. Each phase must be fully functional and tested before moving to the next.

## Eight-Phase Development Roadmap

1. **Backend Foundation** *(Completed)*
2. **Redis Task Queue and Worker Engine** *(Completed)*
3. **Concurrency and Distributed Workers** *(Completed)*
4. **Priority and Delayed Job Scheduling** *(Completed)*
5. Fault Tolerance and Recovery *(5A–5B Completed; 5C–5D Pending)*
6. Advanced Distributed API Rate Limiting
7. Monitoring Dashboard
8. Final Testing and Deployment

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
│   └── services/ (__init__.py, job_service.py)
├── task_queue/
│   ├── __init__.py
│   ├── redis_client.py
│   ├── producer.py
│   └── dead_letter.py
├── scheduler/
│   ├── __init__.py
│   ├── scheduler.py
│   └── scheduling_queue.py
├── workers/
│   ├── __init__.py
│   ├── worker.py
│   ├── tasks.py
│   └── retry_policy.py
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
│   └── test_fault_tolerance.py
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

## Remaining Phase 5 Stages

- **5C**: Crash recovery (`XAUTOCLAIM` / expired leases) and PostgreSQL–Redis reconciliation.
- **5D**: API idempotency keys, full integration tests, and comprehensive README update.
