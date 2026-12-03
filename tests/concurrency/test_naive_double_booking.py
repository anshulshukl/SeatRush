import asyncio
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import httpx
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import settings
from app.core.db import get_db_session
from app.core.redis_client import get_redis_client
from app.main import app
from app.models import Booking, Event, Payment, Seat, User


async def test_naive_endpoint_reproduces_double_booking(
    session_maker: async_sessionmaker[AsyncSession],
) -> None:
    """Documented 'before' test: naive read-then-write allows double booking under concurrency."""
    previous_strategy = settings.booking_strategy
    previous_delay = settings.naive_race_delay_ms
    previous_rl = settings.rate_limit_enabled
    settings.booking_strategy = "naive"
    settings.naive_race_delay_ms = 50
    settings.rate_limit_enabled = False

    async def override_get_db() -> AsyncIterator[AsyncSession]:
        async with session_maker() as session:
            yield session

    app.dependency_overrides[get_db_session] = override_get_db
    app.dependency_overrides[get_redis_client] = lambda: None

    try:
        num_clients = 25
        user_ids: list[uuid.UUID] = []
        event_id = uuid.uuid4()
        seat_id = uuid.uuid4()

        async with session_maker() as setup_session:
            await setup_session.execute(
                text(
                    "TRUNCATE TABLE notifications, processed_messages, idempotency_keys, "
                    "outbox_events, payments, bookings, holds, seats, events, users CASCADE"
                )
            )
            for idx in range(num_clients):
                uid = uuid.uuid4()
                user_ids.append(uid)
                setup_session.add(
                    User(id=uid, email=f"naive-user-{idx}@example.com", name=f"User {idx}")
                )

            setup_session.add(
                Event(
                    id=event_id,
                    title="Naive Race Concert",
                    category="concert",
                    venue="Test Arena",
                    starts_at=datetime.now(UTC) + timedelta(days=1),
                    total_seats=1,
                )
            )
            setup_session.add(
                Seat(
                    id=seat_id,
                    event_id=event_id,
                    section="VIP",
                    row_label="A",
                    seat_number="1",
                    price_cents=10000,
                    status="AVAILABLE",
                )
            )
            await setup_session.commit()

        barrier = asyncio.Barrier(num_clients)
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:

            async def attempt_book(uid: uuid.UUID) -> httpx.Response:
                await barrier.wait()
                return await client.post(
                    "/bookings",
                    headers={"Idempotency-Key": f"naive-{uid}"},
                    json={
                        "user_id": str(uid),
                        "event_id": str(event_id),
                        "seat_id": str(seat_id),
                    },
                )

            responses = await asyncio.gather(*(attempt_book(uid) for uid in user_ids))

        success_responses = [r for r in responses if r.status_code == 201]
        assert len(success_responses) > 1, (
            f"Expected naive booking to allow >1 concurrent bookings for 1 seat, "
            f"got {len(success_responses)} successes"
        )

        async with session_maker() as verify_session:
            booking_count = (
                await verify_session.execute(
                    select(func.count())
                    .select_from(Booking)
                    .where(Booking.seat_id == seat_id)
                )
            ).scalar_one()
            payment_count = (
                await verify_session.execute(
                    select(func.count())
                    .select_from(Payment)
                    .where(Payment.status == "SUCCEEDED")
                )
            ).scalar_one()

        assert booking_count > 1
        assert payment_count > 1
    finally:
        app.dependency_overrides.clear()
        settings.booking_strategy = previous_strategy
        settings.naive_race_delay_ms = previous_delay
        settings.rate_limit_enabled = previous_rl
