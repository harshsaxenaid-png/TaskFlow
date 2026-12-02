# TaskFlow

TaskFlow is a distributed task processing engine with advanced API rate limiting. Phase 2 integrates Redis Streams and an independent asynchronous worker engine so submitted jobs execute in the background.

## Architecture

```text
Client → FastAPI → PostgreSQL (pending) → Redis Streams (XADD) → Worker (XREADGROUP) → Task Execution → PostgreSQL (completed/failed) → Redis (XACK)
```

- **PostgreSQL** is the source of truth for job metadata, status, payloads, results, and errors.
- **Redis Streams** (`taskflow:jobs`, consumer group `taskflow:workers`) delivers job IDs to the worker process.
- **Worker** (`workers/worker.py`) consumes one job at a time using blocking `XREADGROUP`, updates `running` → `completed` / `failed`, and acknowledges messages with `XACK` only after the final database commit succeeds.

## Technology Stack

- Python 3.12
- FastAPI
- PostgreSQL 16 + SQLAlchemy 2.0 (async) + `asyncpg`
- Redis 7.4 (AOF persistence) + `redis-py` (`redis.asyncio`)
- Alembic
- Docker Compose
- Pytest & HTTPX

## Setup and Run

### Docker Compose (Recommended)

1. Optionally copy `.env.example` to `.env` to customize settings:
   ```bash
   cp .env.example .env
   ```
2. Build and start all services (`db`, `redis`, `api`, `worker`):
   ```bash
   docker-compose up --build -d
   ```
3. Verify health and Swagger UI:
   - Health check: `http://localhost:8000/health` (returns PostgreSQL and Redis status)
   - Swagger UI: `http://localhost:8000/docs`

### Independent Worker Control

Stop or start the worker independently of the API:

```bash
docker-compose stop worker
docker-compose start worker
```

## Available API Endpoints

- `POST /api/v1/jobs` — Submit a job (`201 Created`; returns `503` with `job_id` if Redis enqueueing fails)
- `GET /api/v1/jobs/{job_id}` — Retrieve complete job details, including `result` or `error`
- `GET /api/v1/jobs/{job_id}/status` — Retrieve job status and timestamps
- `GET /api/v1/jobs` — List jobs with `limit`, `offset`, and optional `status` filter
- `GET /health` — Check application, PostgreSQL, and Redis health

## Demonstration Tasks

1. **`generate_report`**:
   ```bash
   curl -X POST http://localhost:8000/api/v1/jobs \
     -H "Content-Type: application/json" \
     -d '{"task_type": "generate_report", "payload": {"report_id": 101}, "priority": 5}'
   ```
2. **`echo`**:
   ```bash
   curl -X POST http://localhost:8000/api/v1/jobs \
     -H "Content-Type: application/json" \
     -d '{"task_type": "echo", "payload": {"message": "hello"}, "priority": 5}'
   ```
3. **`fail_task`**:
   ```bash
   curl -X POST http://localhost:8000/api/v1/jobs \
     -H "Content-Type: application/json" \
     -d '{"task_type": "fail_task", "payload": {"message": "simulated failure"}}'
   ```

Inspect job status and results:

```bash
curl http://localhost:8000/api/v1/jobs/<job_id>/status
curl http://localhost:8000/api/v1/jobs/<job_id>
```

## Redis Streams Verification

Inspect pending messages and consumer group state:

```bash
docker exec taskflow_redis redis-cli XPENDING taskflow:jobs taskflow:workers
docker exec taskflow_redis redis-cli XINFO GROUPS taskflow:jobs
```

## Testing

Ensure isolated test databases (`taskflow_test` in PostgreSQL and Redis DB `1`) are available, then run:

```bash
.venv/bin/pytest -v
```
