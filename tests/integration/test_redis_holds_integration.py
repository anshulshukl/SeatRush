import asyncio
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import httpx
import redis.asyncio as aioredis
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import settings
from app.core.db import get_db_session
from app.core.redis_client import get_redis_client, hold_lock_key, release_hold_in_redis
from app.main import app
from app.models import Booking, Event, Hold, Seat, User
from app.workers.hold_sweeper import sweep_expired_holds


async def _seed_event_and_users(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    num_users: int,
) -> tuple[uuid.UUID, uuid.UUID, list[uuid.UUID]]:
    event_id = uuid.uuid4()
    seat_id = uuid.uuid4()
    user_ids: list[uuid.UUID] = []

    async with session_maker() as session:
        await session.execute(
            text(
                "TRUNCATE TABLE notifications, processed_messages, idempotency_keys, "
                "outbox_events, payments, bookings, holds, seats, events, users CASCADE"
            )
        )
        session.add(
            Event(
                id=event_id,
                title="Redis Hold Concert",
                category="concert",
                venue="Arena",
                starts_at=datetime.now(UTC) + timedelta(days=1),
                total_seats=1,
            )
        )
        session.add(
            Seat(
                id=seat_id,
                event_id=event_id,
                section="A",
                row_label="1",
                seat_number="1",
                price_cents=5000,
                status="AVAILABLE",
            )
        )
        for idx in range(num_users):
            uid = uuid.uuid4()
            user_ids.append(uid)
            session.add(User(id=uid, email=f"hold-user-{idx}@example.com", name=f"User {idx}"))
        await session.commit()

    return event_id, seat_id, user_ids


async def test_redis_hold_contention_owner_release_and_fencing_token(
    session_maker: async_sessionmaker[AsyncSession],
    redis_url: str,
) -> None:
    redis_client = aioredis.from_url(redis_url, encoding="utf-8", decode_responses=True)
    await redis_client.flushdb()

    async def override_get_db() -> AsyncIterator[AsyncSession]:
        async with session_maker() as session:
            yield session

    previous_async = settings.async_payments_enabled
    previous_rl = settings.rate_limit_enabled
    settings.async_payments_enabled = False
    settings.rate_limit_enabled = False
    app.dependency_overrides[get_db_session] = override_get_db
    app.dependency_overrides[get_redis_client] = lambda: redis_client

    try:
        event_id, seat_id, user_ids = await _seed_event_and_users(session_maker, num_users=30)
        transport = httpx.ASGITransport(app=app)

        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # 1. 30 concurrent users fight to hold 1 seat -> exactly 1 succeeds.
            barrier = asyncio.Barrier(len(user_ids))

            async def try_hold(uid: uuid.UUID) -> httpx.Response:
                await barrier.wait()
                return await client.post(
                    f"/events/{event_id}/seats/{seat_id}/hold",
                    json={"user_id": str(uid), "ttl_seconds": 1},
                )

            responses = await asyncio.gather(*(try_hold(uid) for uid in user_ids))
            won = [r for r in responses if r.status_code == 201]
            lost = [r for r in responses if r.status_code == 409]
            assert len(won) == 1
            assert len(lost) == len(user_ids) - 1

            first_hold = won[0].json()
            first_user = uuid.UUID(first_hold["user_id"])
            other_user = next(u for u in user_ids if u != first_user)

            # 2. Foreign user cannot release the hold (API + Lua owner check).
            forbidden_res = await client.delete(
                f"/holds/{first_hold['id']}",
                params={"user_id": str(other_user)},
            )
            assert forbidden_res.status_code == 403
            lua_res = await release_hold_in_redis(
                redis_client,
                event_id=str(event_id),
                seat_id=str(seat_id),
                expected_owner_value=f"{other_user}:{first_hold['id']}",
            )
            assert lua_res == -1

            # 3. Wait for TTL=1s to expire, then second user acquires hold with higher token.
            await asyncio.sleep(1.2)
            second_res = await client.post(
                f"/events/{event_id}/seats/{seat_id}/hold",
                json={"user_id": str(other_user), "ttl_seconds": 60},
            )
            assert second_res.status_code == 201
            second_hold = second_res.json()
            assert second_hold["fencing_token"] > first_hold["fencing_token"]

            # 4. Slow first user attempts to confirm with stale fencing token -> 409.
            stale_confirm = await client.post(
                "/bookings",
                headers={"Idempotency-Key": "stale-confirm"},
                json={
                    "user_id": str(first_user),
                    "event_id": str(event_id),
                    "seat_id": str(seat_id),
                    "hold_id": first_hold["id"],
                    "fencing_token": first_hold["fencing_token"],
                },
            )
            assert stale_confirm.status_code == 409

            # 5. Current holder confirms with valid fencing token -> 201.
            valid_confirm = await client.post(
                "/bookings",
                headers={"Idempotency-Key": "valid-confirm"},
                json={
                    "user_id": str(other_user),
                    "event_id": str(event_id),
                    "seat_id": str(seat_id),
                    "hold_id": second_hold["id"],
                    "fencing_token": second_hold["fencing_token"],
                },
            )
            assert valid_confirm.status_code == 201
            assert await redis_client.get(hold_lock_key(str(event_id), str(seat_id))) is None
    finally:
        settings.async_payments_enabled = previous_async
        settings.rate_limit_enabled = previous_rl
        app.dependency_overrides.clear()
        await redis_client.aclose()


async def test_sweeper_reconciles_expired_holds(
    session_maker: async_sessionmaker[AsyncSession],
) -> None:
    event_id, seat_id, user_ids = await _seed_event_and_users(session_maker, num_users=1)

    async with session_maker() as session:
        hold = Hold(
            id=uuid.uuid4(),
            event_id=event_id,
            seat_id=seat_id,
            user_id=user_ids[0],
            fencing_token=1,
            status="ACTIVE",
            expires_at=datetime.now(UTC) - timedelta(seconds=5),
        )
        seat = await session.get(Seat, seat_id)
        assert seat is not None
        seat.status = "HELD"
        seat.last_fencing_token = 1
        session.add(hold)
        await session.commit()

        cleaned = await sweep_expired_holds(session)
        assert cleaned == 1

        refreshed_hold = await session.get(Hold, hold.id)
        refreshed_seat = await session.get(Seat, seat_id)
        assert refreshed_hold is not None and refreshed_hold.status == "EXPIRED"
        assert refreshed_seat is not None and refreshed_seat.status == "AVAILABLE"


async def test_redis_outage_degrades_to_postgres_with_zero_double_holds(
    session_maker: async_sessionmaker[AsyncSession],
) -> None:
    # Point at an unused local port with tight timeout to simulate Redis outage.
    dead_redis = aioredis.from_url(
        "redis://127.0.0.1:6399/0",
        encoding="utf-8",
        decode_responses=True,
        socket_connect_timeout=0.1,
        socket_timeout=0.1,
    )

    async def override_get_db() -> AsyncIterator[AsyncSession]:
        async with session_maker() as session:
            yield session

    previous_rl = settings.rate_limit_enabled
    settings.rate_limit_enabled = False
    app.dependency_overrides[get_db_session] = override_get_db
    app.dependency_overrides[get_redis_client] = lambda: dead_redis

    try:
        event_id, seat_id, user_ids = await _seed_event_and_users(session_maker, num_users=20)
        transport = httpx.ASGITransport(app=app)
        barrier = asyncio.Barrier(len(user_ids))

        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:

            async def try_hold(uid: uuid.UUID) -> httpx.Response:
                await barrier.wait()
                return await client.post(
                    f"/events/{event_id}/seats/{seat_id}/hold",
                    json={"user_id": str(uid)},
                )

            responses = await asyncio.gather(*(try_hold(uid) for uid in user_ids))

        won = [r for r in responses if r.status_code == 201]
        lost = [r for r in responses if r.status_code == 409]
        assert len(won) == 1
        assert len(lost) == len(user_ids) - 1
        assert won[0].json()["lock_backend"] == "postgres_fallback"

        async with session_maker() as verify_session:
            active_holds = (
                await verify_session.execute(
                    select(func.count())
                    .select_from(Hold)
                    .where(Hold.seat_id == seat_id, Hold.status == "ACTIVE")
                )
            ).scalar_one()
            assert active_holds == 1
            confirmed_bookings = (
                await verify_session.execute(
                    select(func.count())
                    .select_from(Booking)
                    .where(Booking.seat_id == seat_id, Booking.status == "CONFIRMED")
                )
            ).scalar_one()
            assert confirmed_bookings == 0
    finally:
        settings.rate_limit_enabled = previous_rl
        app.dependency_overrides.clear()
        await dead_redis.aclose()
