import asyncio
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import settings
from app.core.db import get_db_session
from app.core.redis_client import get_redis_client
from app.main import app
from app.models import Booking, Event, Payment, Seat, User


async def _run_contention_round(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    strategy: str,
    num_requests: int,
    num_seats: int,
) -> None:
    """Seed `num_seats` and `num_requests` users, then fire all bookings concurrently."""
    previous_strategy = settings.booking_strategy
    previous_rl = settings.rate_limit_enabled
    settings.booking_strategy = strategy  # type: ignore[assignment]
    settings.rate_limit_enabled = False

    async def override_get_db() -> AsyncIterator[AsyncSession]:
        async with session_maker() as session:
            yield session

    app.dependency_overrides[get_db_session] = override_get_db
    app.dependency_overrides[get_redis_client] = lambda: None

    try:
        event_id = uuid.uuid4()
        user_ids: list[uuid.UUID] = []
        seat_ids: list[uuid.UUID] = []

        async with session_maker() as setup_session:
            await setup_session.execute(
                text(
                    "TRUNCATE TABLE notifications, processed_messages, idempotency_keys, "
                    "outbox_events, payments, bookings, holds, seats, events, users CASCADE"
                )
            )
            setup_session.add(
                Event(
                    id=event_id,
                    title=f"Contention Event ({strategy})",
                    category="concert",
                    venue="Main Stadium",
                    starts_at=datetime.now(UTC) + timedelta(days=1),
                    total_seats=num_seats,
                )
            )
            for idx in range(num_seats):
                sid = uuid.uuid4()
                seat_ids.append(sid)
                setup_session.add(
                    Seat(
                        id=sid,
                        event_id=event_id,
                        section="Floor",
                        row_label=chr(ord("A") + (idx // 10)),
                        seat_number=str((idx % 10) + 1),
                        price_cents=5000,
                        status="AVAILABLE",
                    )
                )
            for idx in range(num_requests):
                uid = uuid.uuid4()
                user_ids.append(uid)
                setup_session.add(
                    User(id=uid, email=f"{strategy}-u-{idx}@example.com", name=f"User {idx}")
                )
            await setup_session.commit()

        barrier = asyncio.Barrier(num_requests)
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://test",
            timeout=60.0,
        ) as client:

            async def attempt(req_idx: int) -> httpx.Response:
                await barrier.wait()
                return await client.post(
                    "/bookings",
                    headers={"Idempotency-Key": f"{strategy}-{req_idx}-{uuid.uuid4()}"},
                    json={
                        "user_id": str(user_ids[req_idx]),
                        "event_id": str(event_id),
                        "seat_id": str(seat_ids[req_idx % num_seats]),
                    },
                )

            responses = await asyncio.gather(*(attempt(i) for i in range(num_requests)))

        created = [r for r in responses if r.status_code == 201]
        conflicts = [r for r in responses if r.status_code == 409]
        unexpected = [r for r in responses if r.status_code not in (201, 409)]

        assert not unexpected, (
            f"Unexpected HTTP statuses for {strategy}: "
            f"{[(r.status_code, r.text) for r in unexpected[:5]]}"
        )
        assert len(created) == num_seats
        assert len(conflicts) == num_requests - num_seats

        async with session_maker() as verify_session:
            confirmed_count = (
                await verify_session.execute(
                    select(func.count())
                    .select_from(Booking)
                    .where(Booking.event_id == event_id, Booking.status == "CONFIRMED")
                )
            ).scalar_one()
            distinct_seats = (
                await verify_session.execute(
                    select(func.count(func.distinct(Booking.seat_id))).where(
                        Booking.event_id == event_id,
                        Booking.status == "CONFIRMED",
                    )
                )
            ).scalar_one()
            booked_seats = (
                await verify_session.execute(
                    select(func.count())
                    .select_from(Seat)
                    .where(Seat.event_id == event_id, Seat.status == "BOOKED")
                )
            ).scalar_one()
            succeeded_payments = (
                await verify_session.execute(
                    select(func.count())
                    .select_from(Payment)
                    .where(Payment.status == "SUCCEEDED")
                )
            ).scalar_one()

        assert confirmed_count == num_seats
        assert distinct_seats == num_seats
        assert booked_seats == num_seats
        assert succeeded_payments == num_seats
    finally:
        app.dependency_overrides.clear()
        settings.booking_strategy = previous_strategy
        settings.rate_limit_enabled = previous_rl


@pytest.mark.parametrize("strategy", ["pessimistic", "optimistic"])
async def test_1000_concurrent_requests_for_50_seats(
    session_maker: async_sessionmaker[AsyncSession],
    strategy: str,
) -> None:
    """1,000 concurrent requests for 50 seats -> 50 confirmed, 0 double bookings."""
    await _run_contention_round(
        session_maker,
        strategy=strategy,
        num_requests=1000,
        num_seats=50,
    )


@pytest.mark.parametrize("strategy", ["pessimistic", "optimistic"])
async def test_repeated_runs_zero_double_bookings(
    session_maker: async_sessionmaker[AsyncSession],
    strategy: str,
) -> None:
    """Repeated high-contention runs consistently yield exact seat count with zero doubles."""
    for _ in range(3):
        await _run_contention_round(
            session_maker,
            strategy=strategy,
            num_requests=150,
            num_seats=10,
        )
