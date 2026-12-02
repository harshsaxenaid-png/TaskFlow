# TaskFlow — Project Context

## Overall Project Objective

Build **TaskFlow**, a distributed task processing engine with advanced API rate limiting, developed incrementally across 8 phases. Each phase must be fully functional and tested before moving to the next.

## Eight-Phase Development Roadmap

1. **Backend Foundation** *(Completed)*
2. **Redis Task Queue and Worker Engine** *(Completed)*
3. **Concurrency and Distributed Workers** *(Completed)*
4. Priority and Delayed Job Scheduling
5. Fault Tolerance and Recovery
6. Advanced Distributed API Rate Limiting
7. Monitoring Dashboard
8. Final Testing and Deployment

## Current Folder Structure

```text
TaskFlow/
├── app/
│   ├── __init__.py
│   ├── main.py
│   ├── api/
│   │   ├── __init__.py
│   │   └── jobs.py
│   ├── core/
│   │   ├── __init__.py
│   │   └── config.py
│   ├── db/
│   │   ├── __init__.py
│   │   └── session.py
│   ├── models/
│   │   ├── __init__.py
│   │   └── job.py
│   ├── schemas/
│   │   ├── __init__.py
│   │   └── job.py
│   └── services/
│       ├── __init__.py
│       └── job_service.py
├── task_queue/
│   ├── __init__.py
│   ├── redis_client.py
│   └── producer.py
├── workers/
│   ├── __init__.py
│   ├── worker.py
│   └── tasks.py
├── migrations/
│   ├── env.py
│   ├── script.py.mako
│   └── versions/
│       └── 0001_create_jobs_table.py
├── tests/
│   ├── __init__.py
│   ├── conftest.py
│   ├── test_jobs.py
│   ├── test_worker_queue.py
│   └── test_worker_concurrency.py
├── alembic.ini
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── .env.example
├── .gitignore
├── PROJECT_CONTEXT.md
└── README.md
```

## Phase 3 Implementation Details

- **Bounded Concurrency** (`workers/worker.py`, `app/core/config.py`):
  - Added `WORKER_CONCURRENCY` (validated `>= 1`, default `3`) and `WORKER_SHUTDOWN_GRACE_SECONDS` (validated `> 0`, default `10.0`).
  - `Worker.run_forever` tracks active `asyncio.Task`s in `self._active_tasks` bounded by `self.concurrency` and an `asyncio.Semaphore`.
  - `XREADGROUP` requests `count=available_slots` so the worker never prefetches more messages than free execution slots. When all slots are occupied, it waits for either a task completion or `stop_event`.
- **Worker Identity & Structured Logging**:
  - `default_consumer_name()` generates `worker-<hostname>-<pid>-<uuid8>` when `REDIS_CONSUMER_NAME` is unset, ensuring unique identities across Docker Compose replicas.
  - Logs include `consumer`, `job_id`, lifecycle event, and `duration_ms`.
- **Database Session & Atomic Job Acquisition**:
  - Each concurrent task opens independent short-lived `AsyncSession` instances for acquisition and final persistence; no session is shared across tasks or held open during task execution.
  - Atomic `UPDATE jobs SET status='running', started_at=..., updated_at=... WHERE id=:id AND status='pending' RETURNING task_type, payload` prevents duplicate execution.
  - Terminal jobs (`completed`/`failed`) are acknowledged without re-execution; jobs already `running` on another worker are left unacknowledged and skipped.
- **Graceful Shutdown**:
  - On `SIGINT`/`SIGTERM`, the worker stops reading new messages, drains active tasks up to `WORKER_SHUTDOWN_GRACE_SECONDS`, cancels remaining tasks if the grace period expires without marking them `failed` and without calling `XACK`, then closes Redis and DB pools.
  - `docker-compose.yml` removes `container_name` from `worker` to allow `--scale worker=N`, sets `stop_grace_period: 15s`, and leaves `REDIS_CONSUMER_NAME` unset.

## Verification Results (Phase 3)

- **Pytest**: `.venv/bin/pytest -v` passed **24/24 tests in 6.23s** (8 Phase 1 + 7 Phase 2 + 9 Phase 3 concurrency/shutdown tests).
- **Docker Compose Experiments**:
  - **Exp A** (1 worker, `WORKER_CONCURRENCY=1`, 6 jobs × 0.5s): `completed=6`, `elapsed_s=3.294`, `max_concurrent=1`.
  - **Exp B** (1 worker, `WORKER_CONCURRENCY=3`, 6 jobs × 0.5s): `completed=6`, `elapsed_s=1.235`, `max_concurrent=3`.
  - **Exp C** (3 workers, `WORKER_CONCURRENCY=3`, 18 jobs × 0.5s): `completed=18`, `elapsed_s=1.272`, `max_concurrent=9`; `XINFO CONSUMERS` showed 3 unique consumers and `XPENDING` = `0`.
  - **Exp D** (3 workers, 3 ok + 1 `fail_task`, then scale down to 1): `completed=3`, `failed=1` (`RuntimeError: exp_d_failure`); scaled down to 1 worker and verified 2 additional jobs completed (`elapsed_s=0.649`), `XPENDING` = `0`.

## Known Limitations

- Interrupted jobs cancelled after shutdown grace expiry remain `running` in PostgreSQL and unacknowledged in Redis (recovery deferred to Phase 5).
- `asyncio` concurrency applies to async I/O workloads, not CPU-bound Python parallelism.
- PostgreSQL–Redis consistency gap on `XADD` failure and historical Phase 1 pending jobs remain un-reconciled until Phase 5.

## Phase 4 Requirements (Priority and Delayed Job Scheduling)

- Leverage the existing `priority` field (1–10) for priority-aware scheduling/dispatching.
- Add support for delayed/scheduled job execution (`scheduled_at` via Alembic migration).
- Implement scheduler loop/mechanism to promote due delayed jobs into Redis Streams.
