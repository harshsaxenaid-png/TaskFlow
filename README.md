# TaskFlow

TaskFlow is a distributed task processing engine with advanced API rate limiting. Phase 4 adds priority-based scheduling, delayed job execution (`scheduled_at`), Redis Sorted Sets with atomic Lua queue transfers, duplicate enqueue protection while queued, and bounded stream dispatch.

## Architecture

```text
Client → FastAPI → PostgreSQL (pending) → Redis Sorted Sets (ready / delayed)
                                                    │
                                              Scheduler (Lua)
                                                    │
                                      Redis Streams (taskflow:jobs)
                                                    │
                                     Concurrent Workers (XREADGROUP)
                                                    │
                                    PostgreSQL (completed / failed) → Redis (XACK)
```

- **PostgreSQL** is the source of truth for job metadata, `priority`, `scheduled_at`, status, payloads, results, and errors.
- **Redis Sorted Sets**:
  - `taskflow:scheduler:ready`: Score `-priority` (10 highest, 1 lowest); member `<16-digit-seq>:<job_id>` for strict equal-priority FIFO.
  - `taskflow:scheduler:delayed`: Score `scheduled_at` in Unix milliseconds (rounded upward); member `<job_id>`.
  - `taskflow:scheduler:sequence`: Monotonic counter for ready-queue FIFO ordering.
  - `taskflow:scheduler:membership`: Hash mapping `<job_id>` → JSON metadata (`location`, `priority`, `member`) for duplicate enqueue protection while queued.
- **Atomic Lua Transfers**: Enqueue, delayed-to-ready promotion (using Redis `TIME`), and ready-to-stream dispatch are executed atomically in Redis Lua, inserting into the destination before removing from the source.

## Bounded Stream Dispatch & Configuration

To preserve priority effectiveness, the scheduler limits unread stream lag rather than dumping the entire ready queue into Redis Streams:

```text
available_capacity = max(0, SCHEDULER_MAX_STREAM_BACKLOG - current_unread_lag)
dispatch_count     = min(available_capacity, SCHEDULER_BATCH_SIZE, ready_queue_size)
```

Key environment variables (`.env.example`):

- `SCHEDULER_POLL_INTERVAL_MS=100`
- `SCHEDULER_BATCH_SIZE=50`
- `SCHEDULER_MAX_STREAM_BACKLOG=9`
- `WORKER_CONCURRENCY=3`

## Job Submission Examples

Immediate high-priority job:

```bash
curl -X POST http://localhost:8000/api/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{"task_type": "generate_report", "payload": {"report_id": 101}, "priority": 10}'
```

Delayed job (timezone-aware timestamp, normalized to UTC):

```bash
curl -X POST http://localhost:8000/api/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{"task_type": "generate_report", "payload": {"report_id": 102}, "priority": 5, "scheduled_at": "2030-01-01T10:00:00Z"}'
```

## Docker Compose Commands

```bash
docker-compose up -d --build
docker-compose up -d --scale worker=3
docker-compose ps
docker-compose logs -f scheduler worker
docker-compose up -d --scale worker=1
```

## Lag Failure Diagnostics

If consumer-group `lag` is temporarily unavailable, the scheduler suspends new stream dispatch (preserving ready jobs and continuing delayed promotion) and logs warnings/errors. Inspect stream and group state with:

```bash
docker exec taskflow_redis redis-cli XINFO GROUPS taskflow:jobs
docker exec taskflow_redis redis-cli XINFO STREAM taskflow:jobs
docker exec taskflow_redis redis-cli XPENDING taskflow:jobs taskflow:workers
```

## Phase 4 Verification Results

- **Pytest**: `.venv/bin/pytest -v` passed **33/33 tests in 7.39s**.
- **Exp A (Priority)**: Submitted `[1, 5, 10, 3, 8]`; stream dispatch order matched `[10, 8, 5, 3, 1]`.
- **Exp B (Equal-Priority FIFO)**: 5 jobs with priority `5` dispatched in exact submission order.
- **Exp C (Delayed)**: Immediate job completed while 3s and 5s delayed jobs remained `pending`; both executed strictly after `scheduled_at` (`2026-12-02T12:42:10.801419Z` → `10.852159Z`, `12:42:12.802016Z` → `12.839024Z`).
- **Exp D (Duplicate & Restart)**: 4 concurrent duplicate enqueues returned `duplicate`, `ready_count=1`; after scheduler/worker restart, job completed.
- **Exp E (Dispatch Buffer, 3 workers × concurrency 3, 18 × 0.5s jobs)**:
  - `SCHEDULER_MAX_STREAM_BACKLOG=3`: `18/18` completed in `1.420s` (`12.68 jobs/s`, `max_lag=3`, `max_concurrent=9`).
  - `SCHEDULER_MAX_STREAM_BACKLOG=9`: `18/18` completed in `1.219s` (`14.76 jobs/s`, `max_lag=9`, `max_concurrent=9`).
- **Exp F (Lag Unavailable, isolated Redis DB 1)**: Suspended dispatch (`dispatched=0`, `ready=1`), emitted warning, and automatically resumed (`dispatched=1`, `ready=0`) once group lag recovered.

## Scheduling Guarantees and Limitations

- Priority ordering applies to jobs waiting in `taskflow:scheduler:ready`; running jobs and already-dispatched stream messages are not preempted or reordered.
- Sustained high-priority traffic can cause low-priority starvation (priority aging is not implemented).
- Duplicate enqueue protection applies while a job is in the scheduling queues; retries, DLQ, crash recovery, and reconciliation belong to Phase 5.
