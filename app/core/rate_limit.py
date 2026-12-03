import json
import math
import time
import uuid
from collections import deque
from collections.abc import Awaitable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

import redis.asyncio as aioredis
from fastapi import Request, Response, status
from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint

from app.core.config import settings
from app.core.metrics import RATE_LIMIT_REJECTIONS_TOTAL
from app.core.redis_client import get_redis_client, is_redis_outage

LUA_DIR = Path(__file__).resolve().parent.parent / "lua"
TOKEN_BUCKET_LUA = (LUA_DIR / "token_bucket.lua").read_text(encoding="utf-8")
SLIDING_WINDOW_LUA = (LUA_DIR / "sliding_window.lua").read_text(encoding="utf-8")

EXEMPT_PATHS = {"/", "/health", "/metrics", "/docs", "/redoc", "/openapi.json"}


@dataclass(frozen=True)
class RateLimitRule:
    tier: str
    limit: int
    window_seconds: int


@dataclass(frozen=True)
class RateLimitDecision:
    allowed: bool
    remaining: int
    retry_after_seconds: int
    limit: int
    algorithm: str
    scope: str


class InMemoryFallbackLimiter:
    """Per-process sliding-window fallback used only when Redis is unreachable."""

    def __init__(self) -> None:
        self._windows: dict[str, deque[float]] = {}

    def check(self, key: str, *, limit: int, window_seconds: int) -> tuple[bool, int, int]:
        now = time.monotonic()
        cutoff = now - window_seconds
        bucket = self._windows.setdefault(key, deque())
        while bucket and bucket[0] <= cutoff:
            bucket.popleft()

        if len(bucket) < limit:
            bucket.append(now)
            return True, limit - len(bucket), 0

        retry_after = max(1, math.ceil((bucket[0] + window_seconds) - now))
        return False, 0, retry_after


_fallback_limiter = InMemoryFallbackLimiter()


def resolve_endpoint_tier(method: str, path: str) -> RateLimitRule | None:
    """Classify an incoming HTTP request into a rate-limit tier."""
    if path in EXEMPT_PATHS:
        return None
    if method == "POST" and path == "/bookings":
        return RateLimitRule(
            tier="book",
            limit=settings.rate_limit_book_limit,
            window_seconds=settings.rate_limit_book_window_seconds,
        )
    if "/hold" in path:
        return RateLimitRule(
            tier="hold",
            limit=settings.rate_limit_hold_limit,
            window_seconds=settings.rate_limit_hold_window_seconds,
        )
    return RateLimitRule(
        tier="browse",
        limit=settings.rate_limit_browse_limit,
        window_seconds=settings.rate_limit_browse_window_seconds,
    )


async def evaluate_redis_rate_limit(
    redis_client: aioredis.Redis | None,
    *,
    key: str,
    limit: int,
    window_seconds: int,
    algorithm: str,
    scope: str,
) -> RateLimitDecision:
    """Evaluate a rate limit in Redis via Lua, falling back locally on Redis outage."""
    if redis_client is not None:
        try:
            window_ms = window_seconds * 1000
            if algorithm == "token_bucket":
                refill_rate_per_ms = limit / float(window_ms)
                raw = await cast(
                    Awaitable[list[Any]],
                    redis_client.eval(
                        TOKEN_BUCKET_LUA,
                        1,
                        f"rl:tb:{key}",
                        str(limit),
                        f"{refill_rate_per_ms:.10f}",
                        "1",
                    ),
                )
            else:
                raw = await cast(
                    Awaitable[list[Any]],
                    redis_client.eval(
                        SLIDING_WINDOW_LUA,
                        1,
                        f"rl:sw:{key}",
                        str(limit),
                        str(window_ms),
                        f"{time.time_ns()}:{uuid.uuid4().hex[:8]}",
                    ),
                )

            allowed_flag, remaining, retry_after_ms, cap = (
                int(raw[0]),
                int(raw[1]),
                int(raw[2]),
                int(raw[3]),
            )
            retry_after_s = 0 if allowed_flag == 1 else max(1, math.ceil(retry_after_ms / 1000.0))
            return RateLimitDecision(
                allowed=allowed_flag == 1,
                remaining=max(0, remaining),
                retry_after_seconds=retry_after_s,
                limit=cap,
                algorithm=algorithm,
                scope=scope,
            )
        except Exception as exc:
            if not is_redis_outage(exc):
                raise

    allowed, remaining, retry_s = _fallback_limiter.check(
        key, limit=limit, window_seconds=window_seconds
    )
    return RateLimitDecision(
        allowed=allowed,
        remaining=remaining,
        retry_after_seconds=retry_s,
        limit=limit,
        algorithm=f"{algorithm}_fallback",
        scope=scope,
    )


def _extract_client_ip(request: Request) -> str:
    forwarded = request.headers.get("X-Forwarded-For")
    if forwarded:
        return forwarded.split(",")[0].strip()
    if request.client and request.client.host:
        return request.client.host
    return "unknown"


async def _extract_user_id(request: Request) -> str | None:
    header_uid = request.headers.get("X-User-ID")
    if header_uid:
        return header_uid.strip()
    query_uid = request.query_params.get("user_id")
    if query_uid:
        return query_uid.strip()
    if request.method in ("POST", "PUT", "PATCH"):
        body_bytes = await request.body()
        if body_bytes:
            try:
                parsed: Any = json.loads(body_bytes.decode("utf-8"))
                if isinstance(parsed, dict) and parsed.get("user_id"):
                    return str(parsed["user_id"])
            except ValueError:
                return None
    return None


def _get_active_redis(request: Request) -> aioredis.Redis | None:
    overrides = getattr(request.app, "dependency_overrides", {})
    if get_redis_client in overrides:
        return overrides[get_redis_client]()  # type: ignore[no-any-return]
    return get_redis_client()


class RateLimitMiddleware(BaseHTTPMiddleware):
    """Per-IP and per-user tiered rate limiter powered by Redis Lua scripts."""

    async def dispatch(
        self, request: Request, call_next: RequestResponseEndpoint
    ) -> Response:
        if not settings.rate_limit_enabled:
            return await call_next(request)

        rule = resolve_endpoint_tier(request.method, request.url.path)
        if rule is None:
            return await call_next(request)

        redis_client = _get_active_redis(request)
        client_ip = _extract_client_ip(request)
        user_id = await _extract_user_id(request)
        algo = settings.rate_limit_algorithm

        ip_decision = await evaluate_redis_rate_limit(
            redis_client,
            key=f"{rule.tier}:ip:{client_ip}",
            limit=rule.limit,
            window_seconds=rule.window_seconds,
            algorithm=algo,
            scope="ip",
        )
        if not ip_decision.allowed:
            RATE_LIMIT_REJECTIONS_TOTAL.labels(
                tier=rule.tier, scope="ip", algorithm=ip_decision.algorithm
            ).inc()
            return JSONResponse(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                content={
                    "detail": f"Rate limit exceeded ({rule.tier}/ip)",
                    "retry_after": ip_decision.retry_after_seconds,
                },
                headers={
                    "Retry-After": str(ip_decision.retry_after_seconds),
                    "X-RateLimit-Limit": str(ip_decision.limit),
                    "X-RateLimit-Remaining": "0",
                    "X-RateLimit-Algorithm": ip_decision.algorithm,
                },
            )

        best_decision = ip_decision
        if user_id:
            user_decision = await evaluate_redis_rate_limit(
                redis_client,
                key=f"{rule.tier}:user:{user_id}",
                limit=rule.limit,
                window_seconds=rule.window_seconds,
                algorithm=algo,
                scope="user",
            )
            if not user_decision.allowed:
                RATE_LIMIT_REJECTIONS_TOTAL.labels(
                    tier=rule.tier, scope="user", algorithm=user_decision.algorithm
                ).inc()
                return JSONResponse(
                    status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                    content={
                        "detail": f"Rate limit exceeded ({rule.tier}/user)",
                        "retry_after": user_decision.retry_after_seconds,
                    },
                    headers={
                        "Retry-After": str(user_decision.retry_after_seconds),
                        "X-RateLimit-Limit": str(user_decision.limit),
                        "X-RateLimit-Remaining": "0",
                        "X-RateLimit-Algorithm": user_decision.algorithm,
                    },
                )
            if user_decision.remaining < best_decision.remaining:
                best_decision = user_decision

        response = await call_next(request)
        response.headers["X-RateLimit-Limit"] = str(best_decision.limit)
        response.headers["X-RateLimit-Remaining"] = str(best_decision.remaining)
        response.headers["X-RateLimit-Algorithm"] = best_decision.algorithm
        return response
