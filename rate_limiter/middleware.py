import logging
from typing import Any

from fastapi import status
from fastapi.responses import JSONResponse
from starlette.datastructures import Headers, MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.core.config import get_settings
from rate_limiter.limiter import RateLimiter, RateLimiterError
from rate_limiter.policies import (
    InvalidApiKeyError,
    PolicyRegistry,
    UnknownApiKeyError,
    extract_api_key,
)
from task_queue.redis_client import get_redis_client

logger = logging.getLogger("taskflow.rate_limiter.middleware")

EXCLUDED_PATHS = frozenset({"/health", "/docs", "/docs/oauth2-redirect", "/redoc", "/openapi.json"})


class RateLimitMiddleware:
    """Pure ASGI middleware enforcing distributed Redis rate limits on /api/v1/ endpoints."""

    def __init__(
        self,
        app: ASGIApp,
        limiter: RateLimiter | None = None,
    ) -> None:
        self.app = app
        self._limiter = limiter

    def _is_protected_request(self, scope: Scope) -> bool:
        if scope["type"] != "http":
            return False
        method = scope.get("method", "GET").upper()
        if method == "OPTIONS":
            return False
        path: str = scope.get("path", "")
        if path in EXCLUDED_PATHS:
            return False
        return path.startswith("/api/v1/")

    async def _send_json(
        self,
        scope: Scope,
        receive: Receive,
        send: Send,
        status_code: int,
        detail: str,
        headers: dict[str, str] | None = None,
    ) -> None:
        resp = JSONResponse(
            status_code=status_code,
            content={"detail": detail},
            headers=headers or {},
        )
        await resp(scope, receive, send)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if not self._is_protected_request(scope):
            await self.app(scope, receive, send)
            return

        settings = get_settings()
        if not settings.rate_limit_enabled:
            await self.app(scope, receive, send)
            return

        raw_headers = Headers(scope=scope)
        try:
            api_key = extract_api_key(raw_headers.getlist("X-API-Key"))
        except InvalidApiKeyError as exc:
            await self._send_json(
                scope,
                receive,
                send,
                status.HTTP_422_UNPROCESSABLE_ENTITY,
                str(exc),
            )
            return

        registry = PolicyRegistry.from_settings(settings)
        try:
            identity, policy = registry.resolve(api_key)
        except UnknownApiKeyError:
            await self._send_json(
                scope,
                receive,
                send,
                status.HTTP_401_UNAUTHORIZED,
                "Invalid or unknown X-API-Key",
            )
            return

        fastapi_app: Any = scope.get("app")
        redis_resolver = get_redis_client
        if fastapi_app is not None and hasattr(fastapi_app, "dependency_overrides"):
            redis_resolver = fastapi_app.dependency_overrides.get(
                get_redis_client, get_redis_client
            )
        redis_client = await redis_resolver()

        limiter = self._limiter or RateLimiter(
            redis_timeout_ms=settings.rate_limit_redis_timeout_ms
        )

        try:
            decision = await limiter.check(redis_client, identity, policy)
        except RateLimiterError:
            await self._send_json(
                scope,
                receive,
                send,
                status.HTTP_503_SERVICE_UNAVAILABLE,
                "Rate limiter unavailable",
            )
            return

        rate_headers = {
            "X-RateLimit-Algorithm": decision.algorithm,
            "X-RateLimit-Limit": str(decision.limit),
            "X-RateLimit-Remaining": str(decision.remaining),
        }

        if not decision.allowed:
            rate_headers["Retry-After"] = str(decision.retry_after)
            rate_headers["Cache-Control"] = "no-store"
            await self._send_json(
                scope,
                receive,
                send,
                status.HTTP_429_TOO_MANY_REQUESTS,
                "Rate limit exceeded",
                headers=rate_headers,
            )
            return

        async def send_with_rate_headers(message: Message) -> None:
            if message["type"] == "http.response.start":
                headers = MutableHeaders(scope=message)
                for k, v in rate_headers.items():
                    headers[k] = v
            await send(message)

        await self.app(scope, receive, send_with_rate_headers)

