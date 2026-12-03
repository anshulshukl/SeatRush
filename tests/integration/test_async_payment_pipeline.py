import asyncio
import json
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import httpx
import redis.asyncio as aioredis
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import settings
from app.core.db import get_db_session
from app.core.rabbitmq import connect_rabbitmq, setup_rabbitmq_topology
from app.core.redis_client import get_redis_client
from app.main import app
from app.models import Booking, Event, Hold, Notification, OutboxEvent, Payment, Seat, User
from app.services.payment_gateway import SimulatedPaymentGateway
from app.workers.hold_sweeper import sweep_expired_holds
from app.workers.notification_worker import handle_notification_message
from app.workers.outbox_relay import relay_outbox_batch
from app.workers.payment_worker import handle_payment_message


async def _setup_user_event_seat(
    session_maker: async_sessionmaker[AsyncSession],
) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID]:
    uid, eid, sid = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    async with session_maker() as session:
        await session.execute(
            text(
                "TRUNCATE TABLE notifications, processed_messages, idempotency_keys, "
                "outbox_events, payments, bookings, holds, seats, events, users CASCADE"
            )
        )
        session.add(User(id=uid, email="async-user@example.com", name="Async User"))
        session.add(
            Event(
                id=eid,
                title="Async Pipeline Concert",
                category="concert",
                venue="Hall A",
                starts_at=datetime.now(UTC) + timedelta(days=1),
                total_seats=1,
            )
        )
        await session.flush()
        session.add(
            Seat(
                id=sid,
                event_id=eid,
                section="VIP",
                row_label="A",
                seat_number="1",
                price_cents=8500,
                status="AVAILABLE",
            )
        )
        await session.commit()
    return uid, eid, sid


async def test_end_to_end_idempotent_outbox_payment_and_notification(
    session_maker: async_sessionmaker[AsyncSession],
    redis_url: str,
    rabbitmq_url: str,
) -> None:
    redis_client = aioredis.from_url(redis_url, encoding="utf-8", decode_responses=True)
    await redis_client.flushdb()
    rmq_conn = await connect_rabbitmq(rabbitmq_url)

    previous_async = settings.async_payments_enabled
    settings.async_payments_enabled = True

    async def override_get_db() -> AsyncIterator[AsyncSession]:
        async with session_maker() as session:
            yield session

    app.dependency_overrides[get_db_session] = override_get_db
    app.dependency_overrides[get_redis_client] = lambda: redis_client

    try:
        uid, eid, sid = await _setup_user_event_seat(session_maker)
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            hold_resp = await client.post(
                f"/events/{eid}/seats/{sid}/hold",
                json={"user_id": str(uid), "ttl_seconds": 300},
            )
            assert hold_resp.status_code == 201
            hold_data = hold_resp.json()

            booking_payload = {
                "user_id": str(uid),
                "event_id": str(eid),
                "seat_id": str(sid),
                "hold_id": hold_data["id"],
                "fencing_token": hold_data["fencing_token"],
            }
            idem_key = f"idem-{uuid.uuid4()}"

            first = await client.post(
                "/bookings",
                headers={"Idempotency-Key": idem_key, "X-Request-ID": "trace-42"},
                json=booking_payload,
            )
            assert first.status_code == 201
            assert first.json()["status"] == "PENDING_PAYMENT"

            # Repeat exact same request -> replayed response, no duplicate booking/payment/outbox.
            replay = await client.post(
                "/bookings",
                headers={"Idempotency-Key": idem_key},
                json=booking_payload,
            )
            assert replay.status_code == 201
            assert replay.headers.get("X-Idempotency-Replayed") == "true"
            assert replay.json()["id"] == first.json()["id"]

            # Reusing same Idempotency-Key with a different payload -> 422.
            mismatch = await client.post(
                "/bookings",
                headers={"Idempotency-Key": idem_key},
                json={**booking_payload, "fencing_token": 999},
            )
            assert mismatch.status_code == 422

        channel = await rmq_conn.channel(publisher_confirms=True)
        topology = await setup_rabbitmq_topology(channel, retry_delays_ms=(100, 200, 400))
        await topology.payment_queue.purge()
        await topology.notification_queue.purge()

        # Relay `payment.requested` outbox event to RabbitMQ.
        async with session_maker() as session:
            relayed = await relay_outbox_batch(session, topology.events_exchange)
            assert relayed == 1

        msg = None
        for _ in range(30):
            msg = await topology.payment_queue.get(fail=False)
            if msg is not None:
                break
            await asyncio.sleep(0.05)
        assert msg is not None
        gateway = SimulatedPaymentGateway(min_delay_ms=0, max_delay_ms=0, failure_rate=0.0)
        msg_payload = json.loads(msg.body.decode("utf-8"))
        msg_id = msg.message_id or str(uuid.uuid4())

        async with session_maker() as session:
            outcome = await handle_payment_message(
                session,
                redis_client,
                gateway,
                message_id=msg_id,
                payload=msg_payload,
                headers=dict(msg.headers or {}),
                retry_exchange=topology.retry_exchange,
                dlx_exchange=topology.dlx_exchange,
            )
            assert outcome == "confirmed"

            # Simulate duplicate redelivery of the exact same RabbitMQ message.
            dup_outcome = await handle_payment_message(
                session,
                redis_client,
                gateway,
                message_id=msg_id,
                payload=msg_payload,
                headers=dict(msg.headers or {}),
            )
            assert dup_outcome == "duplicate"
        await msg.ack()

        # Relay `booking.confirmed` outbox event and run notification consumer.
        async with session_maker() as session:
            relayed2 = await relay_outbox_batch(session, topology.events_exchange)
            assert relayed2 == 1

        notif_msg = None
        for _ in range(30):
            notif_msg = await topology.notification_queue.get(fail=False)
            if notif_msg is not None:
                break
            await asyncio.sleep(0.05)
        assert notif_msg is not None
        notif_payload = json.loads(notif_msg.body.decode("utf-8"))
        notif_headers = dict(notif_msg.headers or {})
        async with session_maker() as session:
            notif_outcome = await handle_notification_message(
                session,
                message_id=notif_msg.message_id or str(uuid.uuid4()),
                event_type=str(notif_headers.get("event_type", "booking.confirmed")),
                payload=notif_payload,
            )
            assert notif_outcome == "sent"
        await notif_msg.ack()

        # Verify final Postgres state.
        async with session_maker() as verify_session:
            booking = await verify_session.get(Booking, uuid.UUID(first.json()["id"]))
            assert booking is not None and booking.status == "CONFIRMED"
            notif_count = (
                await verify_session.execute(select(func.count()).select_from(Notification))
            ).scalar_one()
            assert notif_count == 1
            unpublished = (
                await verify_session.execute(
                    select(func.count())
                    .select_from(OutboxEvent)
                    .where(OutboxEvent.status != "PUBLISHED")
                )
            ).scalar_one()
            assert unpublished == 0
    finally:
        settings.async_payments_enabled = previous_async
        app.dependency_overrides.clear()
        await rmq_conn.close()
        await redis_client.aclose()


async def test_late_payment_after_hold_expiry_triggers_auto_refund(
    session_maker: async_sessionmaker[AsyncSession],
    redis_url: str,
) -> None:
    redis_client = aioredis.from_url(redis_url, encoding="utf-8", decode_responses=True)
    await redis_client.flushdb()

    uid, eid, sid = await _setup_user_event_seat(session_maker)
    hid, bid, pid = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()

    async with session_maker() as session:
        seat = await session.get(Seat, sid)
        assert seat is not None
        seat.status = "HELD"
        seat.last_fencing_token = 1
        session.add(
            Hold(
                id=hid,
                event_id=eid,
                seat_id=sid,
                user_id=uid,
                fencing_token=1,
                status="ACTIVE",
                expires_at=datetime.now(UTC) - timedelta(seconds=1),
            )
        )
        await session.flush()
        session.add(
            Booking(
                id=bid,
                user_id=uid,
                event_id=eid,
                seat_id=sid,
                hold_id=hid,
                fencing_token=1,
                status="PENDING_PAYMENT",
                amount_cents=8500,
            )
        )
        await session.flush()
        session.add(
            Payment(
                id=pid,
                booking_id=bid,
                user_id=uid,
                amount_cents=8500,
                status="INITIATED",
                idempotency_key=f"pay:{bid}",
            )
        )
        await session.commit()

        # Sweeper expires the hold before the late payment arrives.
        cleaned = await sweep_expired_holds(session)
        assert cleaned == 1

        gateway = SimulatedPaymentGateway(min_delay_ms=0, max_delay_ms=0, failure_rate=0.0)
        outcome = await handle_payment_message(
            session,
            redis_client,
            gateway,
            message_id=str(uuid.uuid4()),
            payload={"booking_id": str(bid), "payment_id": str(pid)},
            headers={},
        )
        assert outcome == "refunded"

        payment = await session.get(Payment, pid)
        booking = await session.get(Booking, bid)
        refreshed_seat = await session.get(Seat, sid)
        assert payment is not None and payment.status == "REFUNDED"
        assert payment.refund_reason == "HOLD_EXPIRED"
        assert booking is not None and booking.status == "EXPIRED"
        assert refreshed_seat is not None and refreshed_seat.status == "AVAILABLE"

    await redis_client.aclose()


async def test_transient_errors_retry_via_ttl_and_route_to_dlq(
    session_maker: async_sessionmaker[AsyncSession],
    rabbitmq_url: str,
) -> None:
    uid, eid, sid = await _setup_user_event_seat(session_maker)
    bid, pid = uuid.uuid4(), uuid.uuid4()

    async with session_maker() as session:
        session.add(
            Booking(
                id=bid,
                user_id=uid,
                event_id=eid,
                seat_id=sid,
                status="PENDING_PAYMENT",
                amount_cents=8500,
            )
        )
        await session.flush()
        session.add(
            Payment(
                id=pid,
                booking_id=bid,
                user_id=uid,
                amount_cents=8500,
                status="INITIATED",
                idempotency_key=f"pay:{bid}",
            )
        )
        await session.commit()

    rmq_conn = await connect_rabbitmq(rabbitmq_url)
    try:
        channel = await rmq_conn.channel(publisher_confirms=True)
        topology = await setup_rabbitmq_topology(channel, retry_delays_ms=(100, 200, 400))
        await topology.payment_queue.purge()
        await topology.payment_dlq.purge()

        gateway = SimulatedPaymentGateway(
            min_delay_ms=0, max_delay_ms=0, failure_rate=0.0, transient_error_rate=1.0
        )
        msg_id = str(uuid.uuid4())
        payload = {"booking_id": str(bid), "payment_id": str(pid)}

        async with session_maker() as session:
            # First attempt fails transiently -> scheduled on payment.retry.1 (100ms TTL)
            outcome1 = await handle_payment_message(
                session,
                None,
                gateway,
                message_id=msg_id,
                payload=payload,
                headers={},
                retry_exchange=topology.retry_exchange,
                dlx_exchange=topology.dlx_exchange,
                max_retries=1,
            )
            assert outcome1 == "retried"

        # Poll until 100ms TTL expires and message dead-letters back to payment.requested.q
        retried_msg = None
        for _ in range(50):
            retried_msg = await topology.payment_queue.get(fail=False)
            if retried_msg is not None:
                break
            await asyncio.sleep(0.05)
        assert retried_msg is not None

        async with session_maker() as session:
            outcome2 = await handle_payment_message(
                session,
                None,
                gateway,
                message_id=retried_msg.message_id or msg_id,
                payload=json.loads(retried_msg.body.decode("utf-8")),
                headers=dict(retried_msg.headers or {}),
                retry_exchange=topology.retry_exchange,
                dlx_exchange=topology.dlx_exchange,
                max_retries=1,
            )
            assert outcome2 == "dlq"
        await retried_msg.ack()

        dlq_msg = None
        for _ in range(30):
            dlq_msg = await topology.payment_dlq.get(fail=False)
            if dlq_msg is not None:
                break
            await asyncio.sleep(0.05)
        assert dlq_msg is not None
        await dlq_msg.ack()
    finally:
        await rmq_conn.close()
