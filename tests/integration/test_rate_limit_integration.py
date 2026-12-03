import asyncio
import uuid

import httpx
import pytest
import redis.asyncio as aioredis
from fastapi import FastAPI

from app.core.config import settings
from app.core.load_shed import LoadShedMiddleware
from app.core.rate_limit import RateLimitMiddleware
from app.core.redis_client import get_redis_client


@pytest.mark.parametrize("algorithm", ["token_bucket", "sliding_window"])
async def test_real_redis_lua_rate_limiters(
    redis_url: str,
    monkeypatch: pytest.MonkeyPatch,
    algorithm: str,
) -> None:
    redis_client = aioredis.from_url(redis_url, encoding="utf-8", decode_responses=True)
    await redis_client.flushdb()

    monkeypatch.setattr(settings, "rate_limit_enabled", True)
    monkeypatch.setattr(settings, "rate_limit_algorithm", algorithm)
    monkeypatch.setattr(settings, "rate_limit_book_limit", 3)
    monkeypatch.setattr(settings, "rate_limit_book_window_seconds", 2)
    monkeypatch.setattr(settings, "rate_limit_browse_limit", 6)
    monkeypatch.setattr(settings, "rate_limit_browse_window_seconds", 2)

    test_app = FastAPI()
    test_app.add_middleware(RateLimitMiddleware)
    test_app.add_middleware(LoadShedMiddleware)
    test_app.dependency_overrides[get_redis_client] = lambda: redis_client

    @test_app.get("/events")
    async def events() -> dict[str, str]:
        return {"ok": "browse"}

    @test_app.post("/bookings")
    async def book(payload: dict[str, str]) -> dict[str, str]:
        return {"ok": payload["user_id"]}

    try:
        transport = httpx.ASGITransport(app=test_app)
        uid = str(uuid.uuid4())
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            book_codes = []
            for _ in range(5):
                r = await client.post(
                    "/bookings",
                    headers={"X-Forwarded-For": "10.10.1.1"},
                    json={"user_id": uid},
                )
                book_codes.append(r.status_code)
            assert book_codes == [200, 200, 200, 429, 429]

            # Browse tier is independent and still allows requests.
            browse_r = await client.get("/events", headers={"X-Forwarded-For": "10.10.1.1"})
            assert browse_r.status_code == 200

            # After 2s window, booking quota recovers.
            await asyncio.sleep(2.1)
            recovered = await client.post(
                "/bookings",
                headers={"X-Forwarded-For": "10.10.1.1"},
                json={"user_id": uid},
            )
            assert recovered.status_code == 200
    finally:
        await redis_client.aclose()
