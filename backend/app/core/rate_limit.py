"""Bounded in-memory sliding-window HTTP rate limiter middleware."""

import time
from collections import deque
from typing import Callable, Deque, Dict

from fastapi import Request, Response, status
from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware

_MAX_TRACKED_CLIENTS = 2048


class RateLimitMiddleware(BaseHTTPMiddleware):
    """Per-client IP sliding-window rate limiter with bounded memory."""

    def __init__(
        self,
        app: Callable,
        *,
        enabled: bool = True,
        max_requests_per_minute: int = 120,
    ) -> None:
        super().__init__(app)
        self._enabled = enabled
        self._limit = max(1, max_requests_per_minute)
        self._window_seconds = 60.0
        self._buckets: Dict[str, Deque[float]] = {}

    def _client_key(self, request: Request) -> str:
        if request.client and request.client.host:
            return request.client.host
        return "unknown"

    def _evict_if_full(self) -> None:
        if len(self._buckets) >= _MAX_TRACKED_CLIENTS:
            oldest_key = next(iter(self._buckets), None)
            if oldest_key is not None:
                del self._buckets[oldest_key]

    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        if not self._enabled:
            return await call_next(request)

        # Exempt health probes from rate limiting
        path = request.url.path
        if path == "/health" or path.startswith("/api/v1/health"):
            return await call_next(request)

        now = time.monotonic()
        cutoff = now - self._window_seconds
        key = self._client_key(request)

        bucket = self._buckets.get(key)
        if bucket is None:
            self._evict_if_full()
            bucket = deque()
            self._buckets[key] = bucket

        while bucket and bucket[0] < cutoff:
            bucket.popleft()

        if len(bucket) >= self._limit:
            return JSONResponse(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                content={
                    "error": {
                        "code": "rate_limit_exceeded",
                        "message": "Too many requests; please retry shortly.",
                    }
                },
            )

        bucket.append(now)
        return await call_next(request)
