from collections.abc import Awaitable
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any, cast

import redis.asyncio as aioredis
from redis.exceptions import RedisError

from app.core.config import settings

LUA_DIR = Path(__file__).resolve().parent.parent / "lua"
HOLD_ACQUIRE_LUA = (LUA_DIR / "hold_acquire.lua").read_text(encoding="utf-8")
HOLD_RELEASE_LUA = (LUA_DIR / "hold_release.lua").read_text(encoding="utf-8")


@dataclass(frozen=True)
class RedisHoldResult:
    acquired: bool
    fencing_token: int
    ttl_ms: int


def hold_lock_key(event_id: str, seat_id: str) -> str:
    return f"seat_hold:{event_id}:{seat_id}"


def hold_fence_key(event_id: str, seat_id: str) -> str:
    return f"seat_fence:{event_id}:{seat_id}"


def hold_owner_value(user_id: str, hold_id: str) -> str:
    return f"{user_id}:{hold_id}"


def events_cache_key() -> str:
    return "cache:events:list"


def event_seats_cache_key(event_id: str) -> str:
    return f"cache:event:{event_id}:seats"


@lru_cache(maxsize=1)
def get_redis_client() -> aioredis.Redis:
    """Return a lazily initialized async Redis client with short timeouts for fast fallback."""
    return aioredis.from_url(
        settings.redis_url,
        encoding="utf-8",
        decode_responses=True,
        socket_connect_timeout=settings.redis_socket_timeout_seconds,
        socket_timeout=settings.redis_socket_timeout_seconds,
    )


async def acquire_hold_in_redis(
    client: aioredis.Redis,
    *,
    event_id: str,
    seat_id: str,
    owner_value: str,
    ttl_ms: int,
) -> RedisHoldResult:
    """Run hold_acquire.lua atomically against Redis."""
    raw = await cast(
        Awaitable[list[Any]],
        client.eval(
            HOLD_ACQUIRE_LUA,
            2,
            hold_lock_key(event_id, seat_id),
            hold_fence_key(event_id, seat_id),
            owner_value,
            str(ttl_ms),
        ),
    )
    acquired_flag, token, returned_ttl = int(raw[0]), int(raw[1]), int(raw[2])
    return RedisHoldResult(
        acquired=acquired_flag == 1,
        fencing_token=token,
        ttl_ms=returned_ttl,
    )


async def release_hold_in_redis(
    client: aioredis.Redis,
    *,
    event_id: str,
    seat_id: str,
    expected_owner_value: str,
) -> int:
    """Run hold_release.lua atomically against Redis (1=deleted, 0=missing, -1=not owner)."""
    result = await cast(
        Awaitable[int],
        client.eval(
            HOLD_RELEASE_LUA,
            1,
            hold_lock_key(event_id, seat_id),
            expected_owner_value,
        ),
    )
    return int(result)


def is_redis_outage(exc: Exception) -> bool:
    """Return True if an exception represents Redis unavailability/timeout."""
    return isinstance(exc, (RedisError, OSError, TimeoutError))
