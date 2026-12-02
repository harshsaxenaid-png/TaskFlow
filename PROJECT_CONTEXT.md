# TaskFlow — Project Context

## Overall Project Objective

Build **TaskFlow**, a distributed task processing engine with advanced API rate limiting, developed incrementally across 8 phases. Each phase must be fully functional and tested before moving to the next.

## Eight-Phase Development Roadmap

1. **Backend Foundation** *(Completed)*
2. **Redis Task Queue and Worker Engine** *(Completed)*
3. Concurrency and Distributed Workers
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
│   └── test_worker_queue.py
├── alembic.ini
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── .env.example
├── .gitignore
├── PROJECT_CONTEXT.md
└── README.md
```

## Implemented Features

### Phase 1
- FastAPI application, async SQLAlchemy 2.0 + `asyncpg`, `jobs` table + Alembic migration `0001_create_jobs_table`, REST CRUD/list/health endpoints, and Docker Compose for API + PostgreSQL.

### Phase 2
- **Redis Streams Integration** (`task_queue/redis_client.py`, `task_queue/producer.py`):
  - `redis:7.4-alpine` with AOF persistence (`--appendonly yes`), `redis_data` volume, health check, and localhost-bound port `127.0.0.1:6379:6379`.
  - Stream name: `taskflow:jobs` (`REDIS_STREAM_NAME`).
  - Consumer group: `taskflow:workers` (`REDIS_CONSUMER_GROUP`), created idempotently with `XGROUP CREATE ... 0-0 MKSTREAM` (handling `BUSYGROUP` specifically).
- **Producer** (`app/services/job_service.py`, `app/api/jobs.py`):
  - Commits `pending` job to PostgreSQL first, then publishes `{"job_id": "<uuid>"}` via `XADD`.
  - On Redis publication failure, retains the DB record, logs the failure with `job_id`, and returns HTTP `503` with `job_id`.
- **Worker Engine & Task Handlers** (`workers/worker.py`, `workers/tasks.py`):
  - Standalone `asyncio` worker using blocking `XREADGROUP` (`>`), processing one job at a time.
  - Short-lived DB sessions: commits `running` + `started_at` before task execution, executes task outside any DB transaction, commits `completed`/`failed` + `result`/`error` + `completed_at`, and calls `XACK` only after the final DB commit succeeds.
  - Task registry with `generate_report`, `echo`, and `fail_task`; unsupported task types fail cleanly.
- **Health Endpoint** (`app/main.py`):
  - `GET /health` checks both PostgreSQL and Redis connectivity.

## Job Lifecycle & Acknowledgement Strategy

- Lifecycle: `pending → running → completed` or `failed`.
- **At-least-once delivery**: Redis messages are acknowledged (`XACK`) only after the final PostgreSQL status commit succeeds. If final DB persistence fails, the message remains pending in Redis.

## Known Limitations

- **PostgreSQL–Redis consistency gap**: If PostgreSQL commit succeeds and Redis `XADD` fails, the job remains `pending` in PostgreSQL without being queued (API returns `503` with `job_id`). Automatic reconciliation will be added in Phase 5.
- **Phase 1 historical jobs**: Jobs created in Phase 1 before Redis integration remain `pending` because they were never published to Redis Streams.
- **Single-threaded worker**: Only one worker processing one job at a time is implemented; concurrency, retries, DLQ, and crash recovery of abandoned pending messages belong to Phases 3 and 5.

## Verification Results (Phase 2)

- **Docker Compose**: All 4 services (`taskflow_db`, `taskflow_redis`, `taskflow_api`, `taskflow_worker`) built and running.
- **End-to-End Verification**:
  - `GET /health` → `200 OK` (`{"status":"healthy","database":"connected","redis":"connected"}`).
  - Stopped `worker`, submitted `generate_report` (`5c1cefd7-2438-4418-b0ff-dbc4dd2de624`), confirmed `pending`; started `worker` and confirmed `completed` with result.
  - Submitted `fail_task` (`786a7efc-aa6a-4b00-8b3f-e3f9f879a1f6`), confirmed `failed` with `RuntimeError: docker_fail_test`.
  - Verified `XPENDING taskflow:jobs taskflow:workers` returned `0`.
  - Restarted all containers (`docker-compose restart`) and confirmed job results persisted.
- **Pytest**: `.venv/bin/pytest -v` passed **15/15 tests in 2.77s** (8 Phase 1 tests + 7 Phase 2 tests).

## Next Phase Requirements (Phase 3: Concurrency and Distributed Workers)

- Support concurrent task execution within a worker (bounded `asyncio` concurrency) and multiple worker instances/replicas.
- Ensure safe coordination and locking/atomic state transitions across distributed workers.
- Add concurrency and multi-worker integration tests.
