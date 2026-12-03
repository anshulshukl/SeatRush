import asyncio
import json
import logging
import uuid
from datetime import UTC, datetime
from typing import Any

import redis.asyncio as aioredis
from aio_pika import DeliveryMode, Message
from aio_pika.abc import AbstractChannel, AbstractExchange, AbstractIncomingMessage
from prometheus_client import start_http_server
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.db import get_session_factory
from app.core.logging import configure_logging, request_id_var, set_request_id
from app.core.metrics import (
    BOOKINGS_TOTAL,
    DLQ_MESSAGES_TOTAL,
    RABBITMQ_QUEUE_DEPTH_GAUGE,
    WORKER_RETRIES_TOTAL,
)
from app.core.rabbitmq import (
    NOTIFICATION_DLQ,
    NOTIFICATION_QUEUE,
    PAYMENT_DLQ,
    PAYMENT_QUEUE,
    connect_rabbitmq,
    setup_rabbitmq_topology,
)
from app.core.redis_client import get_redis_client
from app.models import Booking, Hold, OutboxEvent, Payment, ProcessedMessage, Seat
from app.services.hold_service import _best_effort_release_redis
from app.services.payment_gateway import (
    PermanentPaymentError,
    SimulatedPaymentGateway,
    TransientGatewayError,
)

logger = logging.getLogger(__name__)
CONSUMER_NAME = "payment-worker"


async def _mark_processed(session: AsyncSession, message_id: str) -> None:
    stmt = (
        pg_insert(ProcessedMessage)
        .values(consumer_name=CONSUMER_NAME, message_id=message_id)
        .on_conflict_do_nothing(index_elements=["consumer_name", "message_id"])
    )
    await session.execute(stmt)


async def _publish_retry_or_dlq(
    *,
    body_bytes: bytes,
    message_id: str,
    headers: dict[str, Any],
    retry_exchange: AbstractExchange | None,
    dlx_exchange: AbstractExchange | None,
    max_retries: int,
    reason: str,
) -> str:
    retry_count = int(headers.get("x-retry-count", 0))
    next_headers = dict(headers)

    if retry_count < max_retries and retry_exchange is not None:
        next_attempt = retry_count + 1
        next_headers["x-retry-count"] = next_attempt
        next_headers["x-last-error"] = reason
        msg = Message(
            body=body_bytes,
            message_id=message_id,
            content_type="application/json",
            delivery_mode=DeliveryMode.PERSISTENT,
            headers=next_headers,
        )
        await retry_exchange.publish(msg, routing_key=f"payment.retry.{next_attempt}")
        WORKER_RETRIES_TOTAL.labels(worker=CONSUMER_NAME).inc()
        return "retried"

    if dlx_exchange is not None:
        next_headers["x-dlq-reason"] = reason
        msg = Message(
            body=body_bytes,
            message_id=message_id,
            content_type="application/json",
            delivery_mode=DeliveryMode.PERSISTENT,
            headers=next_headers,
        )
        await dlx_exchange.publish(msg, routing_key=PAYMENT_DLQ)
    DLQ_MESSAGES_TOTAL.labels(worker=CONSUMER_NAME, reason="max_retries_or_poison").inc()
    return "dlq"


async def handle_payment_message(
    session: AsyncSession,
    redis_client: aioredis.Redis | None,
    gateway: SimulatedPaymentGateway,
    *,
    message_id: str,
    payload: dict[str, Any],
    headers: dict[str, Any],
    retry_exchange: AbstractExchange | None = None,
    dlx_exchange: AbstractExchange | None = None,
    max_retries: int | None = None,
) -> str:
    """Process a `payment.requested` event idempotently with retries, DLQ, and auto-refund."""
    existing_proc = await session.get(ProcessedMessage, (CONSUMER_NAME, message_id))
    if existing_proc is not None:
        return "duplicate"

    try:
        booking_id = uuid.UUID(str(payload["booking_id"]))
        payment_id = uuid.UUID(str(payload["payment_id"]))
    except (KeyError, ValueError) as exc:
        body_bytes = json.dumps(payload).encode("utf-8")
        return await _publish_retry_or_dlq(
            body_bytes=body_bytes,
            message_id=message_id,
            headers=headers,
            retry_exchange=None,
            dlx_exchange=dlx_exchange,
            max_retries=0,
            reason=f"Malformed payload: {exc}",
        )

    payment = await session.get(Payment, payment_id)
    booking = await session.get(Booking, booking_id)
    if payment is None or booking is None:
        body_bytes = json.dumps(payload).encode("utf-8")
        return await _publish_retry_or_dlq(
            body_bytes=body_bytes,
            message_id=message_id,
            headers=headers,
            retry_exchange=None,
            dlx_exchange=dlx_exchange,
            max_retries=0,
            reason="Booking or payment record missing",
        )

    if payment.status in ("SUCCEEDED", "REFUNDED", "FAILED"):
        await _mark_processed(session, message_id)
        await session.commit()
        return "already_terminal"

    # Step 2: Execute external gateway call WITHOUT holding DB row locks.
    effective_max_retries = (
        max_retries if max_retries is not None else len(settings.payment_retry_delays_ms)
    )
    charge_result = None
    permanent_failure_reason: str | None = None

    try:
        charge_result = await gateway.charge(
            payment_id=payment.id,
            amount_cents=payment.amount_cents,
        )
    except TransientGatewayError as exc:
        body_bytes = json.dumps(payload).encode("utf-8")
        return await _publish_retry_or_dlq(
            body_bytes=body_bytes,
            message_id=message_id,
            headers=headers,
            retry_exchange=retry_exchange,
            dlx_exchange=dlx_exchange,
            max_retries=effective_max_retries,
            reason=str(exc),
        )
    except PermanentPaymentError as exc:
        permanent_failure_reason = str(exc)

    # Step 3: Short ACID reconciliation transaction under FOR UPDATE locks.
    session.expire_all()
    booking = (
        await session.execute(select(Booking).where(Booking.id == booking_id).with_for_update())
    ).scalar_one()
    payment = (
        await session.execute(select(Payment).where(Payment.id == payment_id).with_for_update())
    ).scalar_one()
    seat = (
        await session.execute(select(Seat).where(Seat.id == booking.seat_id).with_for_update())
    ).scalar_one_or_none()
    hold = None
    if booking.hold_id is not None:
        hold = (
            await session.execute(select(Hold).where(Hold.id == booking.hold_id).with_for_update())
        ).scalar_one_or_none()

    now = datetime.now(UTC)
    if payment.status in ("SUCCEEDED", "REFUNDED", "FAILED"):
        if charge_result is not None:
            await gateway.refund(
                gateway_ref=charge_result.gateway_ref,
                amount_cents=payment.amount_cents,
                reason="DUPLICATE_CHARGE",
            )
        await _mark_processed(session, message_id)
        await session.commit()
        return "already_terminal"

    request_id = headers.get("request_id")
    outbox_headers = {"request_id": request_id} if request_id else {}

    if permanent_failure_reason is not None:
        payment.status = "FAILED"
        payment.updated_at = now
        booking.status = "FAILED"
        booking.updated_at = now
        if hold is not None and hold.status == "ACTIVE":
            hold.status = "RELEASED"
            hold.released_at = now
        if (
            seat is not None
            and seat.status == "HELD"
            and seat.last_fencing_token == booking.fencing_token
        ):
            seat.status = "AVAILABLE"
            seat.version += 1

        await _mark_processed(session, message_id)
        await session.commit()
        BOOKINGS_TOTAL.labels(strategy="async", outcome="failed").inc()
        if hold is not None:
            await _best_effort_release_redis(
                redis_client,
                event_id=booking.event_id,
                seat_id=booking.seat_id,
                user_id=booking.user_id,
                hold_id=hold.id,
            )
        return "failed"

    assert charge_result is not None
    hold_valid = (
        hold is not None
        and hold.status == "ACTIVE"
        and hold.expires_at > now
        and booking.status == "PENDING_PAYMENT"
    )
    seat_valid = (
        seat is not None
        and seat.status == "HELD"
        and seat.last_fencing_token == booking.fencing_token
    )

    if hold_valid and seat_valid:
        assert hold is not None and seat is not None
        payment.status = "SUCCEEDED"
        payment.gateway_ref = charge_result.gateway_ref
        payment.updated_at = now

        booking.status = "CONFIRMED"
        booking.confirmed_at = now
        booking.updated_at = now

        hold.status = "CONFIRMED"
        seat.status = "BOOKED"
        seat.version += 1

        session.add(
            OutboxEvent(
                id=uuid.uuid4(),
                aggregate_type="booking",
                aggregate_id=booking.id,
                event_type="booking.confirmed",
                routing_key="booking.confirmed",
                payload={
                    "booking_id": str(booking.id),
                    "user_id": str(booking.user_id),
                    "event_id": str(booking.event_id),
                    "seat_id": str(booking.seat_id),
                    "amount_cents": booking.amount_cents,
                },
                headers=outbox_headers,
            )
        )
        await _mark_processed(session, message_id)
        await session.commit()
        BOOKINGS_TOTAL.labels(strategy="async", outcome="confirmed").inc()
        await _best_effort_release_redis(
            redis_client,
            event_id=booking.event_id,
            seat_id=booking.seat_id,
            user_id=booking.user_id,
            hold_id=hold.id,
        )
        return "confirmed"

    # Hold expired or seat was lost while payment/webhook was in flight -> auto-refund.
    await gateway.refund(
        gateway_ref=charge_result.gateway_ref,
        amount_cents=payment.amount_cents,
        reason="HOLD_EXPIRED",
    )
    payment.status = "REFUNDED"
    payment.gateway_ref = charge_result.gateway_ref
    payment.refund_reason = "HOLD_EXPIRED"
    payment.updated_at = now

    booking.status = "EXPIRED"
    booking.updated_at = now

    if hold is not None and hold.status == "ACTIVE":
        hold.status = "EXPIRED"
        hold.released_at = now
    if (
        seat is not None
        and seat.status == "HELD"
        and seat.last_fencing_token == booking.fencing_token
    ):
        seat.status = "AVAILABLE"
        seat.version += 1

    session.add(
        OutboxEvent(
            id=uuid.uuid4(),
            aggregate_type="booking",
            aggregate_id=booking.id,
            event_type="booking.refunded",
            routing_key="booking.refunded",
            payload={
                "booking_id": str(booking.id),
                "user_id": str(booking.user_id),
                "event_id": str(booking.event_id),
                "seat_id": str(booking.seat_id),
                "amount_cents": booking.amount_cents,
                "refund_reason": "HOLD_EXPIRED",
            },
            headers=outbox_headers,
        )
    )
    await _mark_processed(session, message_id)
    await session.commit()
    BOOKINGS_TOTAL.labels(strategy="async", outcome="refunded").inc()
    if hold is not None:
        await _best_effort_release_redis(
            redis_client,
            event_id=booking.event_id,
            seat_id=booking.seat_id,
            user_id=booking.user_id,
            hold_id=hold.id,
        )
    return "refunded"


async def _poll_queue_depths(channel: AbstractChannel) -> None:
    """Periodically sample RabbitMQ queue depths for Prometheus observability."""
    queues = (
        PAYMENT_QUEUE,
        PAYMENT_DLQ,
        NOTIFICATION_QUEUE,
        NOTIFICATION_DLQ,
        "payment.retry.1",
        "payment.retry.2",
        "payment.retry.3",
    )
    while True:
        for q_name in queues:
            try:
                declared = await channel.declare_queue(q_name, passive=True)
                count = declared.declaration_result.message_count or 0
                RABBITMQ_QUEUE_DEPTH_GAUGE.labels(queue=q_name).set(count)
            except Exception:
                pass
        await asyncio.sleep(5.0)


async def run_payment_worker() -> None:
    """RabbitMQ consumer processing `payment.requested` messages with manual ACKs."""
    configure_logging(service_name="payment-worker", level=settings.log_level)
    start_http_server(settings.metrics_port)
    session_factory = get_session_factory()
    redis_client = get_redis_client()
    gateway = SimulatedPaymentGateway()
    connection = await connect_rabbitmq(settings.rabbitmq_url)

    try:
        channel = await connection.channel(publisher_confirms=True)
        await channel.set_qos(prefetch_count=20)
        topology = await setup_rabbitmq_topology(
            channel, retry_delays_ms=settings.payment_retry_delays_ms
        )
        depth_task = asyncio.create_task(_poll_queue_depths(channel))

        async def on_message(message: AbstractIncomingMessage) -> None:
            message_id = message.message_id or str(uuid.uuid4())
            headers = dict(message.headers or {})
            req_token = (
                set_request_id(str(headers["request_id"])) if headers.get("request_id") else None
            )
            try:
                try:
                    payload = json.loads(message.body.decode("utf-8"))
                except Exception as exc:
                    await _publish_retry_or_dlq(
                        body_bytes=message.body,
                        message_id=message_id,
                        headers=headers,
                        retry_exchange=None,
                        dlx_exchange=topology.dlx_exchange,
                        max_retries=0,
                        reason=f"Invalid JSON: {exc}",
                    )
                    await message.ack()
                    return

                try:
                    async with session_factory() as session:
                        outcome = await handle_payment_message(
                            session,
                            redis_client,
                            gateway,
                            message_id=message_id,
                            payload=payload,
                            headers=headers,
                            retry_exchange=topology.retry_exchange,
                            dlx_exchange=topology.dlx_exchange,
                        )
                    logger.info("Processed payment message %s -> %s", message_id, outcome)
                    await message.ack()
                except Exception as exc:
                    logger.exception("Unhandled error in payment worker for %s", message_id)
                    await _publish_retry_or_dlq(
                        body_bytes=message.body,
                        message_id=message_id,
                        headers=headers,
                        retry_exchange=topology.retry_exchange,
                        dlx_exchange=topology.dlx_exchange,
                        max_retries=len(settings.payment_retry_delays_ms),
                        reason=f"Worker exception: {exc}",
                    )
                    await message.ack()
            finally:
                if req_token is not None:
                    request_id_var.reset(req_token)

        await topology.payment_queue.consume(on_message, no_ack=False)
        logger.info("Payment worker consuming from %s", topology.payment_queue.name)
        await asyncio.Future()
    finally:
        depth_task.cancel()
        await connection.close()


if __name__ == "__main__":
    logging.basicConfig(level=settings.log_level)
    asyncio.run(run_payment_worker())
