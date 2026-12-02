# TaskFlow

TaskFlow is a distributed task processing engine with advanced API rate limiting. Phase 1 establishes the FastAPI backend foundation, PostgreSQL persistence with async SQLAlchemy 2.0, Alembic database migrations, and Docker Compose setup.

## Technology Stack

- Python 3.12
- FastAPI
- PostgreSQL 16
- SQLAlchemy 2.0 (async) + `asyncpg`
- Pydantic & `pydantic-settings`
- Alembic
- Docker Compose
- Pytest & HTTPX

## Setup and Run

### Option 1: Docker Compose (Recommended)

1. Copy `.env.example` to `.env` if you want to customize settings:
   ```bash
   cp .env.example .env
   ```
2. Start PostgreSQL and the FastAPI service (runs `alembic upgrade head` automatically):
   ```bash
   docker-compose up --build -d
   ```
3. Verify the API and Swagger documentation:
   - Health check: `http://localhost:8000/health`
   - Swagger UI: `http://localhost:8000/docs`

### Option 2: Local Development

1. Create and activate a virtual environment, then install dependencies:
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   ```
2. Ensure PostgreSQL is running and create the `taskflow` and `taskflow_test` databases, then copy `.env.example` to `.env` and set `DATABASE_URL` to point to `localhost:5432`.
3. Apply database migrations:
   ```bash
   alembic upgrade head
   ```
4. Start the FastAPI server:
   ```bash
   uvicorn app.main:app --reload
   ```

## Available API Endpoints

- `POST /api/v1/jobs` — Submit a new job (returns `id` and `status` with HTTP `201`)
- `GET /api/v1/jobs/{job_id}` — Retrieve complete job details
- `GET /api/v1/jobs/{job_id}/status` — Retrieve job status and timestamps
- `GET /api/v1/jobs` — List jobs with `limit`, `offset`, and optional `status` filter
- `GET /health` — Check application and PostgreSQL health

## Example API Requests

Submit a job:

```bash
curl -X POST http://localhost:8000/api/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "task_type": "generate_report",
    "payload": {"report_id": 101},
    "priority": 5
  }'
```

List pending jobs:

```bash
curl "http://localhost:8000/api/v1/jobs?status=pending&limit=20&offset=0"
```

## Testing

Ensure the isolated test database (`taskflow_test`) exists and `TEST_DATABASE_URL` is configured, then run:

```bash
pytest -v
```

