# TaskFlow

TaskFlow is a distributed task processing engine with advanced API rate limiting. Phase 3 adds bounded `asyncio` concurrency per worker, atomic job acquisition, graceful shutdown, and horizontal worker scaling with Docker Compose.

## Architecture

```text
Client → FastAPI → PostgreSQL (pending) → Redis Streams (XADD)
                                               │
                 ┌─────────────────────────────┼─────────────────────────────┐
                 ▼                             ▼                             ▼
           Worker Replica 1              Worker Replica 2              Worker Replica N
     (asyncio concurrency <= K)    (asyncio concurrency <= K)    (asyncio concurrency <= K)
                 │                             │                             │
                 └──────────────► PostgreSQL (completed/failed) ◄────────────┘
                                               │
                                         Redis (XACK)
```

- **PostgreSQL** is the source of truth for job metadata, status, payloads, results, and errors.
- **Redis Streams** (`taskflow:jobs`, consumer group `taskflow:workers`) distributes messages across worker replicas.
- **Concurrent Worker** (`workers/worker.py`) bounds active `asyncio` tasks with `WORKER_CONCURRENCY`, fetches at most `available_slots` messages via `XREADGROUP`, atomically transitions `pending → running`, and acknowledges messages only after the final DB commit succeeds.

## Configuration

Key worker environment variables (see `.env.example`):

- `WORKER_CONCURRENCY=3` — Maximum concurrent jobs per worker (positive integer; `1` preserves sequential execution).
- `WORKER_BLOCK_MS=5000` — Finite blocking interval in milliseconds for `XREADGROUP`.
- `WORKER_SHUTDOWN_GRACE_SECONDS=10` — Grace period for active jobs to finish on `SIGINT`/`SIGTERM` (Docker `stop_grace_period` is `15s`).
- `REDIS_CONSUMER_NAME=` — Optional override; when unset, each worker generates a unique `worker-<hostname>-<pid>-<uuid8>` identity.

## Setup and Scaling

Start the default stack (1 API, 1 PostgreSQL, 1 Redis, 1 worker):

```bash
docker-compose up -d --build
```

Scale workers horizontally:

```bash
docker-compose up -d --scale worker=3
docker-compose ps
docker-compose logs -f worker
docker-compose up -d --scale worker=1
```

Inspect Redis consumer-group distribution:

```bash
docker exec taskflow_redis redis-cli XINFO CONSUMERS taskflow:jobs taskflow:workers
docker exec taskflow_redis redis-cli XPENDING taskflow:jobs taskflow:workers
```

## Preliminary Concurrency Experiment Results

Measured using `generate_report` (`0.5s` async sleep per job):

| Experiment | Workers | `WORKER_CONCURRENCY` | Jobs | Completed | Elapsed (s) | Max Observed Concurrent |
| --- | --- | --- | --- | --- | --- | --- |
| A — Sequential | 1 | 1 | 6 | 6 | 3.294 | 1 |
| B — Single Worker Concurrent | 1 | 3 | 6 | 6 | 1.235 | 3 |
| C — Distributed Workers | 3 | 3 | 18 | 18 | 1.272 | 9 |
| D — Failure Isolation | 3 | 3 | 4 (3 ok + 1 fail) | 3 (+1 failed) | 0.670 | 3 |

*Note: `asyncio` concurrency overlaps I/O-bound / `await`-based workloads; it does not provide parallel execution for CPU-bound Python code.*

## Current Limitations

- Interrupted jobs whose grace period expires during shutdown remain `running` in PostgreSQL and unacknowledged in Redis; recovery of abandoned jobs is deferred to Phase 5.
- Retries, DLQ, priority scheduling, and rate limiting are deferred to Phases 4–6.

## Testing

```bash
.venv/bin/pytest -v
```
