import uuid
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

import httpx
import pytest

from app.core.config import Settings
from app.models.job import Job, JobStatus
from app.services.metrics_service import collect_system_metrics
from monitoring.api_client import (
    MAX_PLAYGROUND_CONCURRENCY,
    MAX_PLAYGROUND_REQUESTS,
    TaskFlowApiClient,
    run_rate_limit_burst,
)
from monitoring.telemetry import (
    API_LATENCY_KEY,
    API_OUTCOMES_KEY,
    API_STATUS_CODES_KEY,
    RELIABILITY_METRICS_KEY,
    compute_histogram_percentiles,
    increment_reliability_counter,
    is_latency_tracked_path,
    list_live_services,
    record_api_observation,
    record_service_heartbeat,
    remove_service_heartbeat,
)


def test_histogram_percentile_calculations_empty_normal_and_overflow():
    assert compute_histogram_percentiles({}, 0) == (None, None, False, False)

    # 10 requests: 5 in <=10ms, 4 in <=100ms, 1 in <=500ms
    buckets = {"b_10": 5, "b_100": 4, "b_500": 1}
    p50, p95, p50_ov, p95_ov = compute_histogram_percentiles(buckets, 10)
    assert p50_ov is False
    assert p95_ov is False
    assert p50 is not None and 5.0 <= p50 <= 10.0
    assert p95 is not None and 250.0 <= p95 <= 500.0

    # Overflow p95 (>5000ms)
    overflow_buckets = {"b_10": 90, "b_inf": 10}
    p50_2, p95_2, p50_ov2, p95_ov2 = compute_histogram_percentiles(overflow_buckets, 100)
    assert p50_ov2 is False
    assert p50_2 is not None
    assert p95_ov2 is True
    assert p95_2 is None


def test_latency_path_exclusion():
    assert is_latency_tracked_path("/api/v1/jobs") is True
    assert is_latency_tracked_path("/api/v1/jobs/123") is True
    assert is_latency_tracked_path("/health") is False
    assert is_latency_tracked_path("/docs") is False
    assert is_latency_tracked_path("/api/v1/metrics") is False
    assert is_latency_tracked_path("/api/v1/metrics/queues/preview") is False


@pytest.mark.asyncio
async def test_service_heartbeat_registration_and_expiration(redis_client):
    await record_service_heartbeat(
        redis_client,
        service_type="worker",
        instance_id="worker-live",
        ttl_seconds=15,
        metadata={"concurrency": 3, "in_flight": 1},
    )
    live = await list_live_services(redis_client, "worker", ttl_seconds=15)
    assert len(live) == 1
    assert live[0]["id"] == "worker-live"
    assert live[0]["meta"]["concurrency"] == "3"
    assert live[0]["meta"]["in_flight"] == "1"

    # Simulate an expired heartbeat in the Sorted Set
    await redis_client.zadd("taskflow:monitoring:heartbeats:worker", {"worker-stale": 1000.0})
    live_after = await list_live_services(redis_client, "worker", ttl_seconds=15)
    assert [w["id"] for w in live_after] == ["worker-live"]

    await remove_service_heartbeat(redis_client, "worker", "worker-live")
    assert await list_live_services(redis_client, "worker", ttl_seconds=15) == []


@pytest.mark.asyncio
async def test_metrics_aggregation_capacity_throughput_and_null_lag(
    db_session,
    redis_client,
):
    now = datetime.now(timezone.utc)
    # Create jobs across statuses, attempts, and timestamps
    jobs = [
        Job(
            task_type="echo",
            payload={"n": 1},
            status=JobStatus.PENDING,
            priority=5,
            attempt_count=1,
            max_attempts=3,
        ),
        Job(
            task_type="echo",
            payload={"n": 2},
            status=JobStatus.PENDING,
            priority=5,
            attempt_count=2,
            max_attempts=3,
            next_attempt_at=now + timedelta(seconds=10),
        ),
        Job(
            task_type="echo",
            payload={"n": 3},
            status=JobStatus.RUNNING,
            priority=3,
            attempt_count=1,
            max_attempts=3,
            started_at=now - timedelta(seconds=2),
        ),
        Job(
            task_type="echo",
            payload={"n": 4},
            status=JobStatus.COMPLETED,
            priority=5,
            attempt_count=2,
            max_attempts=3,
            completed_at=now - timedelta(seconds=15),
        ),
        Job(
            task_type="fail_task",
            payload={"n": 5},
            status=JobStatus.FAILED,
            priority=5,
            attempt_count=3,
            max_attempts=3,
            completed_at=now - timedelta(seconds=10),
            dead_lettered_at=now - timedelta(seconds=9),
            last_error="boom",
        ),
    ]
    db_session.add_all(jobs)
    await db_session.commit()

    # Deliberately set max_outstanding_jobs=2 so 3 outstanding => 150% utilization
    cfg = Settings(max_outstanding_jobs=2)

    await record_service_heartbeat(redis_client, "scheduler", "sched-1", ttl_seconds=15)
    await record_api_observation(redis_client, "api-1", 201, 12.0)
    await record_api_observation(redis_client, "api-1", 429, 3.0)
    await increment_reliability_counter(redis_client, "expired_lease_recoveries", 2)
    await increment_reliability_counter(redis_client, "reconciliation_repairs", 1)

    metrics = await collect_system_metrics(db_session, redis_client, settings=cfg)

    assert metrics["availability"] == {
        "database": "connected",
        "redis": "connected",
        "scheduler": "available",
    }
    assert metrics["jobs"]["pending"] == 2
    assert metrics["jobs"]["running"] == 1
    assert metrics["jobs"]["completed"] == 1
    assert metrics["jobs"]["failed"] == 1
    assert metrics["jobs"]["multiple_attempt_jobs"] == 3
    assert metrics["jobs"]["total_additional_attempts"] == 4
    assert metrics["jobs"]["pending_retries"] == 1
    assert metrics["jobs"]["dlq_confirmed"] == 1

    assert metrics["capacity"]["outstanding_jobs"] == 3
    assert metrics["capacity"]["available_capacity"] == 0
    assert metrics["capacity"]["utilization_pct"] == 150.0

    assert metrics["throughput"]["completed_last_60s"] == 1
    assert metrics["throughput"]["failed_last_60s"] == 1
    assert len(metrics["throughput"]["series"]) == 15

    # No consumer group created yet => unread_lag & unacked_messages must be None (unavailable)
    assert metrics["queues"]["unread_lag"] is None
    assert metrics["queues"]["unacked_messages"] is None

    assert metrics["api_traffic"]["observed_requests"] == 2
    assert metrics["api_traffic"]["mean_latency_ms"] == 7.5
    assert metrics["api_traffic"]["status_codes"] == {"201": 1, "429": 1}
    assert metrics["reliability"]["expired_lease_recoveries"] == 2
    assert metrics["reliability"]["reconciliation_repairs"] == 1


@pytest.mark.asyncio
async def test_metrics_and_diagnostic_endpoints(client, db_session, redis_client):
    job = Job(
        task_type="echo",
        payload={"hello": "world"},
        status=JobStatus.FAILED,
        priority=5,
        attempt_count=2,
        max_attempts=3,
        fencing_token=4,
        delivery_generation=2,
        lease_owner="worker-abc",
        idempotency_key="secret-idem-key",
        request_fingerprint="secret-fingerprint-hash",
        last_error="permanent error",
    )
    db_session.add(job)
    await db_session.commit()

    metrics_resp = await client.get("/api/v1/metrics")
    assert metrics_resp.status_code == 200
    mdata = metrics_resp.json()
    assert mdata["jobs"]["failed"] == 1

    preview_resp = await client.get("/api/v1/metrics/queues/preview?limit=10")
    assert preview_resp.status_code == 200
    assert preview_resp.json()["limit"] == 10

    diag_resp = await client.get(f"/api/v1/metrics/jobs/{job.id}")
    assert diag_resp.status_code == 200
    diag = diag_resp.json()
    assert diag["fencing_token"] == 4
    assert diag["delivery_generation"] == 2
    assert diag["lease_owner"] == "worker-abc"
    assert diag["dlq_status"] == "pending_publication"
    assert "idempotency_key" not in diag
    assert "request_fingerprint" not in diag


@pytest.mark.asyncio
async def test_monitoring_failure_does_not_disrupt_job_submission(client):
    with patch(
        "monitoring.telemetry.record_api_observation",
        new=AsyncMock(side_effect=RuntimeError("telemetry redis failure")),
    ):
        resp = await client.post(
            "/api/v1/jobs",
            json={"task_type": "echo", "payload": {"safe": True}},
        )
        assert resp.status_code == 201
        assert resp.json()["status"] == "pending"


def test_dashboard_api_client_error_handling_and_burst_bounds():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/rate-limited":
            return httpx.Response(
                429,
                json={"detail": "Rate limit exceeded"},
                headers={"Retry-After": "4", "X-Instance-ID": "api-1"},
            )
        if request.url.path == "/queue-full":
            return httpx.Response(
                503,
                json={"code": "queue_full", "detail": "Queue capacity full"},
                headers={"Retry-After": "2"},
            )
        if request.url.path == "/conflict":
            return httpx.Response(409, json={"detail": "Idempotency-Key conflict"})
        return httpx.Response(200, json={"ok": True}, headers={"X-Instance-ID": "api-2"})

    transport = httpx.MockTransport(handler)
    client = TaskFlowApiClient(base_url="http://testserver")

    # Patch httpx.Client inside TaskFlowApiClient.request via monkeypatch-style subclass/mock
    orig_client = httpx.Client

    def mock_client_factory(*args, **kwargs):
        kwargs["transport"] = transport
        return orig_client(*args, **kwargs)

    with patch("monitoring.api_client.httpx.Client", side_effect=mock_client_factory):
        rl = client.request("GET", "/rate-limited")
        assert rl.ok is False
        assert rl.status_code == 429
        assert rl.retry_after == 4
        assert rl.instance_id == "api-1"

        qf = client.request("POST", "/queue-full")
        assert qf.ok is False
        assert qf.status_code == 503
        assert qf.error_code == "queue_full"
        assert qf.retry_after == 2

        cf = client.request("POST", "/conflict")
        assert cf.ok is False
        assert cf.status_code == 409

        ok = client.request("GET", "/ok")
        assert ok.ok is True
        assert ok.instance_id == "api-2"

    # Verify burst hard-bounding
    seen = []

    def async_handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.path)
        return httpx.Response(200, json={"items": []}, headers={"X-RateLimit-Remaining": "5"})

    orig_async_client = httpx.AsyncClient

    def mock_async_factory(*args, **kwargs):
        kwargs["transport"] = httpx.MockTransport(async_handler)
        return orig_async_client(*args, **kwargs)

    with patch("monitoring.api_client.httpx.AsyncClient", side_effect=mock_async_factory):
        burst_rows = run_rate_limit_burst(
            base_url="http://testserver",
            api_key="demo",
            total_requests=999,
            concurrency=50,
        )
        assert len(burst_rows) == MAX_PLAYGROUND_REQUESTS
        assert len(seen) == MAX_PLAYGROUND_REQUESTS
        assert MAX_PLAYGROUND_CONCURRENCY == 10

