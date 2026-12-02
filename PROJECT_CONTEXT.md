# TaskFlow — Project Context

## Overall Project Objective

Build **TaskFlow**, a distributed task processing engine with advanced API rate limiting, developed incrementally across 8 phases. Each phase must be fully functional and tested before moving to the next.

## Eight-Phase Development Roadmap

1. **Backend Foundation** *(Completed)*
2. Redis Task Queue and Worker Engine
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
├── migrations/
│   ├── env.py
│   ├── script.py.mako
│   └── versions/
│       └── 0001_create_jobs_table.py
├── tests/
│   ├── __init__.py
│   ├── conftest.py
│   └── test_jobs.py
├── alembic.ini
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── .env.example
├── .gitignore
├── PROJECT_CONTEXT.md
└── README.md
```

## Implemented Features (Phase 1)

- FastAPI application with lifespan management, logging, global unhandled exception handler, and automatic Swagger UI (`/docs`).
- Environment-based configuration via `pydantic-settings` (`app/core/config.py`).
- Async SQLAlchemy 2.0 + `asyncpg` engine and session dependency (`app/db/session.py`).
- `jobs` table model (`app/models/job.py`) with UUID primary key, `task_type`, `payload` (JSONB), `status` enum (`pending`, `running`, `completed`, `failed`), `priority` (1–10, default 5 with DB check constraint), `result` (JSONB), `error` (text), and UTC timestamps (`created_at`, `updated_at`, `started_at`, `completed_at`).
- Alembic async migration setup with initial migration `0001_create_jobs_table`.
- REST endpoints in `app/api/jobs.py` and `app/main.py`:
  - `POST /api/v1/jobs`
  - `GET /api/v1/jobs/{job_id}`
  - `GET /api/v1/jobs/{job_id}/status`
  - `GET /api/v1/jobs`
  - `GET /health`
- Service layer (`app/services/job_service.py`) separating business logic and DB queries from API routes.
- Docker Compose configuration with PostgreSQL 16 health checks and persistent volume.
- Pytest async integration tests (`tests/test_jobs.py`) using an isolated test database (`taskflow_test`).

## Important Architectural Decisions

- **Layer separation**: Routes (`app/api/`), schemas (`app/schemas/`), business logic (`app/services/`), ORM models (`app/models/`), and DB session management (`app/db/`) are kept cleanly separated.
- **Extensible schema**: The `jobs` table uses a PostgreSQL enum for `status` and nullable `result`/`error`/`started_at`/`completed_at` fields so future phases can add scheduling (`scheduled_at`), retries (`retry_count`, `max_retries`), and idempotency (`idempotency_key`) via additive Alembic migrations without redesigning existing columns.
- **No premature execution**: Phase 1 only validates, persists, and retrieves jobs (`pending` status); no Redis queue or worker execution is present yet.

## Current Development Status

- Phase 1 is complete and fully verified with Docker Compose:
  - Local Homebrew `postgresql@14` was stopped (preserving its data) to free port `5432`.
  - `docker-compose up -d --build` built `taskflow-api` and started `taskflow_db` (healthy) and `taskflow_api`.
  - Alembic migration `0001_create_jobs_table` applied cleanly on container startup.
  - `GET /health` returned `200 OK` (`{"status":"healthy","database":"connected"}`) and `GET /docs` returned `200 OK`.
  - Job submission (`POST /api/v1/jobs`), detail retrieval (`GET /api/v1/jobs/{id}`), and status retrieval (`GET /api/v1/jobs/{id}/status`) succeeded, and data persisted across `docker-compose restart`.
  - Pytest integration suite passed **8/8 tests in 0.52s** against the containerized PostgreSQL `taskflow_test` database.

## Next Phase Requirements (Phase 2: Redis Task Queue and Worker Engine)

- Add Redis to `docker-compose.yml` and configuration settings.
- Implement a Redis-backed task queue module (`queue/`) to enqueue job IDs upon `POST /api/v1/jobs`.
- Implement a worker process (`workers/`) that pops jobs from Redis, updates job status (`running` -> `completed` / `failed`), stores `result` or `error`, and updates `started_at` / `completed_at`.
- Add tests covering enqueueing and worker execution.

