import json
import os
import threading
import uuid
from collections import Counter

from locust import HttpUser, between, events, task

WORKLOAD = os.getenv("BENCH_WORKLOAD", "read_job")
API_KEY = os.getenv("BENCH_API_KEY", "").strip()
JOB_IDS = [j.strip() for j in os.getenv("BENCH_JOB_IDS", "").split(",") if j.strip()]
WAIT_MIN = float(os.getenv("BENCH_WAIT_MIN", "0.02"))
WAIT_MAX = float(os.getenv("BENCH_WAIT_MAX", "0.08"))
ALLOW_EXPECTED_REJECTIONS = os.getenv("BENCH_ALLOW_EXPECTED_REJECTIONS", "0") == "1"
STATS_JSON_PATH = os.getenv("BENCH_STATS_JSON", "")
RUN_ID = os.getenv("BENCH_RUN_ID", uuid.uuid4().hex[:8])

_lock = threading.Lock()
_status_counts: Counter[str] = Counter()
_instance_counts: Counter[str] = Counter()
_outcomes: Counter[str] = Counter()


def _record(status_code: int, instance_id: str | None, outcome: str) -> None:
    with _lock:
        _status_counts[str(status_code)] += 1
        if instance_id:
            _instance_counts[instance_id] += 1
        _outcomes[outcome] += 1


@events.test_stop.add_listener
def _on_test_stop(environment, **kwargs) -> None:
    if not STATS_JSON_PATH:
        return
    with _lock:
        payload = {
            "workload": WORKLOAD,
            "status_codes": dict(_status_counts),
            "instance_counts": dict(_instance_counts),
            "outcomes": dict(_outcomes),
        }
    os.makedirs(os.path.dirname(STATS_JSON_PATH), exist_ok=True)
    with open(STATS_JSON_PATH, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, indent=2)


class TaskFlowUser(HttpUser):
    wait_time = between(WAIT_MIN, WAIT_MAX)

    def _headers(self, idempotency_key: str | None = None) -> dict[str, str]:
        hdrs: dict[str, str] = {}
        if API_KEY:
            hdrs["X-API-Key"] = API_KEY
        if idempotency_key:
            hdrs["Idempotency-Key"] = idempotency_key
        return hdrs

    def _handle_response(self, resp, *, is_write: bool = False) -> None:
        inst = resp.headers.get("X-Instance-ID")
        if 200 <= resp.status_code < 300:
            _record(resp.status_code, inst, "accepted")
            resp.success()
            return
        if resp.status_code == 429:
            _record(429, inst, "rate_limited")
            if ALLOW_EXPECTED_REJECTIONS:
                resp.success()
            else:
                resp.failure("Unexpected 429 rate limit")
            return
        if resp.status_code == 503:
            code = None
            try:
                code = resp.json().get("code")
            except Exception:
                code = None
            if code == "queue_full":
                _record(503, inst, "queue_full")
                if ALLOW_EXPECTED_REJECTIONS:
                    resp.success()
                else:
                    resp.failure("Unexpected 503 queue_full")
                return
        _record(resp.status_code, inst, "unexpected_error")
        resp.failure(f"Unexpected HTTP {resp.status_code}")

    def _get_job(self) -> None:
        if not JOB_IDS:
            self._list_jobs()
            return
        job_id = JOB_IDS[hash(uuid.uuid4()) % len(JOB_IDS)]
        with self.client.get(
            f"/api/v1/jobs/{job_id}",
            headers=self._headers(),
            name="/api/v1/jobs/[id]",
            catch_response=True,
        ) as resp:
            self._handle_response(resp)

    def _list_jobs(self) -> None:
        with self.client.get(
            "/api/v1/jobs?limit=20&offset=0",
            headers=self._headers(),
            name="/api/v1/jobs?limit=20",
            catch_response=True,
        ) as resp:
            self._handle_response(resp)

    def _submit_job(self) -> None:
        idem = f"bench-{RUN_ID}-{uuid.uuid4().hex}"
        with self.client.post(
            "/api/v1/jobs",
            headers=self._headers(idempotency_key=idem),
            json={"task_type": "echo", "payload": {"bench_run": RUN_ID}},
            name="/api/v1/jobs [POST]",
            catch_response=True,
        ) as resp:
            self._handle_response(resp, is_write=True)

    @task
    def execute_workload(self) -> None:
        if WORKLOAD == "read_job":
            self._get_job()
        elif WORKLOAD == "list_jobs":
            self._list_jobs()
        elif WORKLOAD == "submit_job":
            self._submit_job()
        elif WORKLOAD == "rate_limit":
            self._list_jobs()
        elif WORKLOAD == "mixed":
            # 70% read, 30% write
            if (uuid.uuid4().int % 10) < 7:
                self._get_job()
            else:
                self._submit_job()
        else:
            self._list_jobs()

