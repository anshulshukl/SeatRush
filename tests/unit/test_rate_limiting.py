import asyncio
import math
import time
import uuid

import httpx
import pytest
from fastapi import FastAPI
from redis.exceptions import ConnectionError as RedisConnectionError

from app.core.config import settings
from app.core.load_shed import LoadShedMiddleware
from app.core.rate_limit import (
    SLIDING_WINDOW_LUA,
    TOKEN_BUCKET_LUA,
    RateLimitMiddleware,
    resolve_endpoint_tier,
)
from app.core.redis_client import get_redis_client


class _SimulatedLimiterRedis:
    """In-memory simulator matching the return contract of token_bucket.lua & sliding_window.lua."""

    def __init__(self) -> None:
        self.buckets: dict[str, tuple[float, float]] = {}
        self.logs: dict[str, list[float]] = {}
        self.now_ms = 1_000_000.0

    async def eval(self, script: str, numkeys: int, *args: str) -> list[int]:
        key = args[0]
        if "HMGET" in script:
            capacity = float(args[1])
            refill_rate = float(args[2])
            requested = float(args[3])
            tokens, last_ms = self.buckets.get(key, (capacity, self.now_ms))
            elapsed = max(0.0, self.now_ms - last_ms)
            tokens = min(capacity, tokens + elapsed * refill_rate)
            if tokens >= requested:
                tokens -= requested
                allowed = 1
                retry_after_ms = 0
            else:
                allowed = 0
                retry_after_ms = max(1, math.ceil((requested - tokens) / refill_rate))
            self.buckets[key] = (tokens, self.now_ms)
            return [allowed, math.floor(tokens), retry_after_ms, int(capacity)]

        limit = int(args[1])
        window_ms = float(args[2])
        cutoff = self.now_ms - window_ms
        entries = [t for t in self.logs.get(key, []) if t > cutoff]
        if len(entries) < limit:
            entries.append(self.now_ms)
            self.logs[key] = entries
            return [1, limit - len(entries), 0, limit]
        oldest = entries[0]
        retry_after_ms = max(1, math.ceil((oldest + window_ms) - self.now_ms))
        self.logs[key] = entries
        return [0, 0, retry_after_ms, limit]


class _BrokenRedis:
    async def eval(self, *args: object, **kwargs: object) -> object:
        raise RedisConnectionError("Redis offline")


def _build_test_app(redis_override: object, *, slow_delay: float = 0.0) -> FastAPI:
    test_app = FastAPI()
    test_app.add_middleware(RateLimitMiddleware)
    test_app.add_middleware(LoadShedMiddleware)
    test_app.dependency_overrides[get_redis_client] = lambda: redis_override

    @test_app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @test_app.get("/events")
    async def events() -> dict[str, str]:
        if slow_delay > 0:
            await asyncio.sleep(slow_delay)
        return {"events": "ok"}

    @test_app.post("/bookings")
    async def book(payload: dict[str, str]) -> dict[str, str]:
        return {"booked_for": payload["user_id"]}

    return test_app


def test_lua_scripts_use_redis_server_time() -> None:
    assert 'redis.call("TIME")' in TOKEN_BUCKET_LUA
    assert 'redis.call("TIME")' in SLIDING_WINDOW_LUA
    assert "ZREMRANGEBYSCORE" in SLIDING_WINDOW_LUA


def test_endpoint_tier_classification() -> None:
    assert resolve_endpoint_tier("GET", "/health") is None
    assert resolve_endpoint_tier("GET", "/metrics") is None
    assert resolve_endpoint_tier("GET", "/events").tier == "browse"  # type: ignore[union-attr]
    assert (
        resolve_endpoint_tier("POST", "/events/1/seats/2/hold").tier  # type: ignore[union-attr]
        == "hold"
    )
    assert resolve_endpoint_tier("POST", "/bookings").tier == "book"  # type: ignore[union-attr]


@pytest.mark.parametrize("algorithm", ["token_bucket", "sliding_window"])
async def test_rate_limiter_enforces_ip_and_user_limits_with_retry_after(
    monkeypatch: pytest.MonkeyPatch,
    algorithm: str,
) -> None:
    monkeypatch.setattr(settings, "rate_limit_enabled", True)
    monkeypatch.setattr(settings, "rate_limit_algorithm", algorithm)
    monkeypatch.setattr(settings, "rate_limit_book_limit", 2)
    monkeypatch.setattr(settings, "rate_limit_book_window_seconds", 10)
    monkeypatch.setattr(settings, "rate_limit_browse_limit", 5)
    monkeypatch.setattr(settings, "rate_limit_browse_window_seconds", 10)

    sim_redis = _SimulatedLimiterRedis()
    test_app = _build_test_app(sim_redis)
    transport = httpx.ASGITransport(app=test_app)

    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # User 1 from IP 10.0.0.1 hits book limit=2 -> 3rd blocked with 429 + Retry-After.
        uid1 = str(uuid.uuid4())
        for expected_status in (200, 200, 429):
            res = await client.post(
                "/bookings",
                headers={"X-Forwarded-For": "10.0.0.1"},
                json={"user_id": uid1},
            )
            assert res.status_code == expected_status
            if expected_status == 429:
                assert int(res.headers["Retry-After"]) >= 1
                assert res.headers["X-RateLimit-Algorithm"] == algorithm

        # Same user rotating IP to 10.0.0.2 is still blocked by per-user limit!
        rotated_ip = await client.post(
            "/bookings",
            headers={"X-Forwarded-For": "10.0.0.2"},
            json={"user_id": uid1},
        )
        assert rotated_ip.status_code == 429

        # Advance simulated clock past window -> quota recovers.
        sim_redis.now_ms += 11_000
        recovered = await client.post(
            "/bookings",
            headers={"X-Forwarded-For": "10.0.0.1"},
            json={"user_id": uid1},
        )
        assert recovered.status_code == 200
        assert recovered.json()["booked_for"] == uid1


async def test_rate_limiter_falls_back_in_memory_when_redis_down(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "rate_limit_enabled", True)
    monkeypatch.setattr(settings, "rate_limit_browse_limit", 2)
    monkeypatch.setattr(settings, "rate_limit_browse_window_seconds", 30)

    test_app = _build_test_app(_BrokenRedis())
    transport = httpx.ASGITransport(app=test_app)
    unique_ip = f"192.168.99.{int(time.time()) % 200 + 1}"

    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        r1 = await client.get("/events", headers={"X-Forwarded-For": unique_ip})
        r2 = await client.get("/events", headers={"X-Forwarded-For": unique_ip})
        r3 = await client.get("/events", headers={"X-Forwarded-For": unique_ip})

    assert r1.status_code == 200
    assert r1.headers["X-RateLimit-Algorithm"].endswith("_fallback")
    assert r2.status_code == 200
    assert r3.status_code == 429


async def test_load_shed_returns_503_when_inflight_exceeds_threshold(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "rate_limit_enabled", False)
    monkeypatch.setattr(settings, "load_shed_enabled", True)
    monkeypatch.setattr(settings, "load_shed_max_inflight", 1)

    test_app = _build_test_app(None, slow_delay=0.15)
    transport = httpx.ASGITransport(app=test_app)

    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        first_task = asyncio.create_task(client.get("/events"))
        await asyncio.sleep(0.03)
        shed_resp = await client.get("/events")
        health_resp = await client.get("/health")
        first_resp = await first_task

    assert first_resp.status_code == 200
    assert shed_resp.status_code == 503
    assert shed_resp.headers["Retry-After"] == "1"
    assert health_resp.status_code == 200
