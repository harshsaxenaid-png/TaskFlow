import uuid

import pytest
from httpx import AsyncClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.job import Job, JobStatus


@pytest.mark.asyncio
async def test_health_endpoint(client: AsyncClient) -> None:
    response = await client.get("/health")
    assert response.status_code == 200
    assert response.json() == {
        "status": "healthy",
        "database": "connected",
        "redis": "connected",
    }


@pytest.mark.asyncio
async def test_create_job_success(client: AsyncClient) -> None:
    payload = {
        "task_type": "generate_report",
        "payload": {"report_id": 101},
        "priority": 5,
    }
    response = await client.post("/api/v1/jobs", json=payload)
    assert response.status_code == 201
    data = response.json()
    assert uuid.UUID(data["id"])
    assert data["status"] == "pending"


@pytest.mark.asyncio
async def test_get_job_success(client: AsyncClient) -> None:
    create_resp = await client.post(
        "/api/v1/jobs",
        json={
            "task_type": "send_email",
            "payload": {"user_id": 42},
            "priority": 8,
        },
    )
    job_id = create_resp.json()["id"]

    response = await client.get(f"/api/v1/jobs/{job_id}")
    assert response.status_code == 200
    data = response.json()
    assert data["id"] == job_id
    assert data["task_type"] == "send_email"
    assert data["payload"] == {"user_id": 42}
    assert data["priority"] == 8
    assert data["status"] == "pending"
    assert data["result"] is None
    assert data["error"] is None
    assert data["started_at"] is None
    assert data["completed_at"] is None
    assert data["created_at"] is not None
    assert data["updated_at"] is not None


@pytest.mark.asyncio
async def test_get_job_status_success(client: AsyncClient) -> None:
    create_resp = await client.post(
        "/api/v1/jobs",
        json={"task_type": "resize_image", "payload": {"image_id": "abc"}},
    )
    job_id = create_resp.json()["id"]

    response = await client.get(f"/api/v1/jobs/{job_id}/status")
    assert response.status_code == 200
    data = response.json()
    assert data["id"] == job_id
    assert data["status"] == "pending"
    assert data["started_at"] is None
    assert data["completed_at"] is None


@pytest.mark.asyncio
async def test_list_and_filter_jobs(client: AsyncClient, db_session: AsyncSession) -> None:
    for i in range(3):
        resp = await client.post(
            "/api/v1/jobs",
            json={"task_type": f"task_{i}", "payload": {"index": i}, "priority": i + 1},
        )
        assert resp.status_code == 201

    completed_job = Job(
        task_type="already_done",
        payload={"ok": True},
        status=JobStatus.COMPLETED,
        priority=10,
    )
    db_session.add(completed_job)
    await db_session.commit()

    list_resp = await client.get("/api/v1/jobs?limit=2&offset=0")
    assert list_resp.status_code == 200
    list_data = list_resp.json()
    assert list_data["total"] == 4
    assert list_data["limit"] == 2
    assert list_data["offset"] == 0
    assert len(list_data["items"]) == 2

    pending_resp = await client.get("/api/v1/jobs?status=pending")
    assert pending_resp.status_code == 200
    pending_data = pending_resp.json()
    assert pending_data["total"] == 3
    assert all(item["status"] == "pending" for item in pending_data["items"])

    completed_resp = await client.get("/api/v1/jobs?status=completed")
    assert completed_resp.status_code == 200
    completed_data = completed_resp.json()
    assert completed_data["total"] == 1
    assert completed_data["items"][0]["task_type"] == "already_done"


@pytest.mark.asyncio
async def test_invalid_input_handling(client: AsyncClient) -> None:
    empty_type_resp = await client.post(
        "/api/v1/jobs",
        json={"task_type": "   ", "payload": {}},
    )
    assert empty_type_resp.status_code == 422

    low_priority_resp = await client.post(
        "/api/v1/jobs",
        json={"task_type": "valid_task", "payload": {}, "priority": 0},
    )
    assert low_priority_resp.status_code == 422

    high_priority_resp = await client.post(
        "/api/v1/jobs",
        json={"task_type": "valid_task", "payload": {}, "priority": 11},
    )
    assert high_priority_resp.status_code == 422

    bad_uuid_resp = await client.get("/api/v1/jobs/not-a-uuid")
    assert bad_uuid_resp.status_code == 422


@pytest.mark.asyncio
async def test_nonexistent_job_handling(client: AsyncClient) -> None:
    missing_id = uuid.uuid4()

    detail_resp = await client.get(f"/api/v1/jobs/{missing_id}")
    assert detail_resp.status_code == 404

    status_resp = await client.get(f"/api/v1/jobs/{missing_id}/status")
    assert status_resp.status_code == 404


@pytest.mark.asyncio
async def test_database_persistence(client: AsyncClient, db_session: AsyncSession) -> None:
    create_resp = await client.post(
        "/api/v1/jobs",
        json={
            "task_type": "persist_check",
            "payload": {"key": "value"},
            "priority": 7,
        },
    )
    assert create_resp.status_code == 201
    job_id = uuid.UUID(create_resp.json()["id"])

    result = await db_session.execute(select(Job).where(Job.id == job_id))
    stored_job = result.scalar_one_or_none()
    assert stored_job is not None
    assert stored_job.task_type == "persist_check"
    assert stored_job.payload == {"key": "value"}
    assert stored_job.priority == 7
    assert stored_job.status == JobStatus.PENDING

