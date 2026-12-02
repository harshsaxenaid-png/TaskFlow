import asyncio
import time
from dataclasses import dataclass
from typing import Any

import httpx


@dataclass
class ApiResult:
    """Normalized HTTP response returned by TaskFlowApiClient."""

    ok: bool
    status_code: int | None
    data: dict[str, Any] | list[Any] | None = None
    headers: dict[str, str] | None = None
    error: str | None = None
    error_code: str | None = None
    retry_after: int | None = None
    instance_id: str | None = None
    latency_ms: float | None = None


class TaskFlowApiClient:
    """Bounded HTTP client for communicating with TaskFlow FastAPI via Nginx."""

    def __init__(
        self,
        base_url: str,
        api_key: str | None = None,
        timeout_seconds: float = 5.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key.strip() if api_key else None
        self.timeout_seconds = timeout_seconds

    def _build_headers(
        self,
        *,
        api_key_override: str | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, str]:
        headers: dict[str, str] = {}
        effective_key = api_key_override if api_key_override is not None else self.api_key
        if effective_key:
            headers["X-API-Key"] = effective_key
        if idempotency_key:
            headers["Idempotency-Key"] = idempotency_key
        return headers

    def _parse_response(self, resp: httpx.Response, latency_ms: float) -> ApiResult:
        headers = {k: v for k, v in resp.headers.items()}
        instance_id = headers.get("x-instance-id") or headers.get("X-Instance-ID")
        retry_after_raw = headers.get("retry-after") or headers.get("Retry-After")
        retry_after: int | None = None
        if retry_after_raw is not None:
            try:
                retry_after = int(retry_after_raw)
            except ValueError:
                retry_after = None

        parsed_body: Any = None
        try:
            parsed_body = resp.json()
        except Exception:
            parsed_body = None

        if 200 <= resp.status_code < 300:
            return ApiResult(
                ok=True,
                status_code=resp.status_code,
                data=parsed_body,
                headers=headers,
                retry_after=retry_after,
                instance_id=instance_id,
                latency_ms=round(latency_ms, 2),
            )

        error_code: str | None = None
        error_msg = f"HTTP {resp.status_code}"
        if isinstance(parsed_body, dict):
            error_code = parsed_body.get("code")
            detail = parsed_body.get("detail")
            if isinstance(detail, str):
                error_msg = detail
            elif isinstance(detail, dict):
                error_code = error_code or detail.get("code")
                error_msg = str(detail.get("detail") or detail)
        elif resp.text:
            error_msg = resp.text[:300]

        return ApiResult(
            ok=False,
            status_code=resp.status_code,
            data=parsed_body if isinstance(parsed_body, (dict, list)) else None,
            headers=headers,
            error=error_msg,
            error_code=error_code,
            retry_after=retry_after,
            instance_id=instance_id,
            latency_ms=round(latency_ms, 2),
        )

    def request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        api_key_override: str | None = None,
        idempotency_key: str | None = None,
    ) -> ApiResult:
        headers = self._build_headers(
            api_key_override=api_key_override,
            idempotency_key=idempotency_key,
        )
        start = time.perf_counter()
        try:
            with httpx.Client(base_url=self.base_url, timeout=self.timeout_seconds) as client:
                resp = client.request(
                    method=method,
                    url=path,
                    params=params,
                    json=json_body,
                    headers=headers,
                )
            elapsed_ms = (time.perf_counter() - start) * 1000.0
            return self._parse_response(resp, elapsed_ms)
        except httpx.TimeoutException:
            return ApiResult(
                ok=False,
                status_code=None,
                error=f"Request timed out after {self.timeout_seconds:.1f}s",
                error_code="timeout",
            )
        except httpx.RequestError as exc:
            return ApiResult(
                ok=False,
                status_code=None,
                error=f"Connection error: {type(exc).__name__}",
                error_code="connection_error",
            )

    def get_health(self) -> ApiResult:
        return self.request("GET", "/health")

    def get_metrics(self) -> ApiResult:
        return self.request("GET", "/api/v1/metrics")

    def get_queues_preview(self, limit: int = 20) -> ApiResult:
        return self.request("GET", "/api/v1/metrics/queues/preview", params={"limit": limit})

    def list_jobs(
        self,
        *,
        status: str | None = None,
        limit: int = 15,
        offset: int = 0,
    ) -> ApiResult:
        params: dict[str, Any] = {"limit": limit, "offset": offset}
        if status and status != "all":
            params["status"] = status
        return self.request("GET", "/api/v1/jobs", params=params)

    def get_job(self, job_id: str) -> ApiResult:
        return self.request("GET", f"/api/v1/jobs/{job_id}")

    def get_job_diagnostics(self, job_id: str) -> ApiResult:
        return self.request("GET", f"/api/v1/metrics/jobs/{job_id}")

    def list_dlq_jobs(self, *, limit: int = 15, offset: int = 0) -> ApiResult:
        return self.request(
            "GET", "/api/v1/jobs/dlq", params={"limit": limit, "offset": offset}
        )

    def submit_job(
        self,
        payload: dict[str, Any],
        *,
        idempotency_key: str | None = None,
        api_key_override: str | None = None,
    ) -> ApiResult:
        return self.request(
            "POST",
            "/api/v1/jobs",
            json_body=payload,
            idempotency_key=idempotency_key,
            api_key_override=api_key_override,
        )


MAX_PLAYGROUND_REQUESTS = 20
MAX_PLAYGROUND_CONCURRENCY = 10


def run_rate_limit_burst(
    *,
    base_url: str,
    api_key: str,
    total_requests: int = 10,
    concurrency: int = 5,
    timeout_seconds: float = 5.0,
) -> list[dict[str, Any]]:
    """Execute a bounded concurrent burst of read-only GET /api/v1/jobs?limit=1 requests."""
    bounded_total = max(1, min(int(total_requests), MAX_PLAYGROUND_REQUESTS))
    bounded_conc = max(1, min(int(concurrency), MAX_PLAYGROUND_CONCURRENCY))

    async def _execute() -> list[dict[str, Any]]:
        sem = asyncio.Semaphore(bounded_conc)
        async with httpx.AsyncClient(
            base_url=base_url.rstrip("/"),
            timeout=timeout_seconds,
        ) as client:
            async def _one(seq: int) -> dict[str, Any]:
                async with sem:
                    start = time.perf_counter()
                    try:
                        resp = await client.get(
                            "/api/v1/jobs",
                            params={"limit": 1},
                            headers={"X-API-Key": api_key},
                        )
                        elapsed_ms = round((time.perf_counter() - start) * 1000.0, 2)
                        return {
                            "seq": seq + 1,
                            "status_code": resp.status_code,
                            "remaining": resp.headers.get("X-RateLimit-Remaining"),
                            "limit": resp.headers.get("X-RateLimit-Limit"),
                            "retry_after": resp.headers.get("Retry-After"),
                            "algorithm": resp.headers.get("X-RateLimit-Algorithm"),
                            "instance_id": resp.headers.get("X-Instance-ID"),
                            "latency_ms": elapsed_ms,
                            "error": None if resp.status_code < 400 else f"HTTP {resp.status_code}",
                        }
                    except httpx.RequestError as exc:
                        elapsed_ms = round((time.perf_counter() - start) * 1000.0, 2)
                        return {
                            "seq": seq + 1,
                            "status_code": None,
                            "remaining": None,
                            "limit": None,
                            "retry_after": None,
                            "algorithm": None,
                            "instance_id": None,
                            "latency_ms": elapsed_ms,
                            "error": type(exc).__name__,
                        }

            return await asyncio.gather(*(_one(i) for i in range(bounded_total)))

    return asyncio.run(_execute())

