import asyncio
import json
import logging
import uuid
from typing import Any

from aio_pika import DeliveryMode, Message
from aio_pika.abc import AbstractIncomingMessage
from prometheus_client import start_http_server
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.db import get_session_factory
from app.core.logging import configure_logging, request_id_var, set_request_id
from app.core.metrics import DLQ_MESSAGES_TOTAL
from app.core.rabbitmq import NOTIFICATION_DLQ, connect_rabbitmq, setup_rabbitmq_topology
from app.models import Notification, ProcessedMessage, User

logger = logging.getLogger(__name__)
CONSUMER_NAME = "notification-worker"


async def handle_notification_message(
    session: AsyncSession,
    *,
    message_id: str,
    event_type: str,
    payload: dict[str, Any],
) -> str:
    """Record a mock email notification idempotently for booking lifecycle events."""
    existing = await session.get(ProcessedMessage, (CONSUMER_NAME, message_id))
    if existing is not None:
        return "duplicate"

    booking_id = uuid.UUID(str(payload["booking_id"]))
    user_id = uuid.UUID(str(payload["user_id"]))
    user = await session.get(User, user_id)
    recipient_email = user.email if user is not None else "unknown@example.com"

    if event_type == "booking.confirmed":
        subject = f"SeatRush Ticket Confirmed ({booking_id})"
        body = (
            f"Your booking {booking_id} for event {payload['event_id']} "
            f"(seat {payload['seat_id']}) is confirmed."
        )
    else:
        subject = f"SeatRush Automatic Refund Issued ({booking_id})"
        body = (
            f"Your payment for booking {booking_id} was automatically refunded "
            f"({payload.get('refund_reason', 'HOLD_EXPIRED')})."
        )

    notif_stmt = (
        pg_insert(Notification)
        .values(
            id=uuid.uuid4(),
            booking_id=booking_id,
            user_id=user_id,
            event_type=event_type,
            recipient_email=recipient_email,
            subject=subject,
            body=body,
            status="SENT",
        )
        .on_conflict_do_nothing(index_elements=["booking_id", "event_type"])
    )
    await session.execute(notif_stmt)

    proc_stmt = (
        pg_insert(ProcessedMessage)
        .values(consumer_name=CONSUMER_NAME, message_id=message_id)
        .on_conflict_do_nothing(index_elements=["consumer_name", "message_id"])
    )
    await session.execute(proc_stmt)
    await session.commit()
    return "sent"


async def run_notification_worker() -> None:
    """RabbitMQ consumer sending mock email notifications with manual ACKs."""
    configure_logging(service_name="notification-worker", level=settings.log_level)
    start_http_server(settings.metrics_port)
    session_factory = get_session_factory()
    connection = await connect_rabbitmq(settings.rabbitmq_url)

    try:
        channel = await connection.channel(publisher_confirms=True)
        await channel.set_qos(prefetch_count=50)
        topology = await setup_rabbitmq_topology(
            channel, retry_delays_ms=settings.payment_retry_delays_ms
        )

        async def on_message(message: AbstractIncomingMessage) -> None:
            message_id = message.message_id or str(uuid.uuid4())
            headers = dict(message.headers or {})
            req_token = (
                set_request_id(str(headers["request_id"])) if headers.get("request_id") else None
            )
            event_type = str(
                headers.get("event_type") or message.routing_key or "booking.confirmed"
            )
            try:
                payload = json.loads(message.body.decode("utf-8"))
                async with session_factory() as session:
                    outcome = await handle_notification_message(
                        session,
                        message_id=message_id,
                        event_type=event_type,
                        payload=payload,
                    )
                logger.info("Notification %s (%s) -> %s", message_id, event_type, outcome)
                await message.ack()
            except Exception as exc:
                logger.exception("Notification worker error for %s", message_id)
                DLQ_MESSAGES_TOTAL.labels(worker=CONSUMER_NAME, reason="unhandled_error").inc()
                dlq_msg = Message(
                    body=message.body,
                    message_id=message_id,
                    content_type="application/json",
                    delivery_mode=DeliveryMode.PERSISTENT,
                    headers={**headers, "x-dlq-reason": str(exc)},
                )
                await topology.dlx_exchange.publish(dlq_msg, routing_key=NOTIFICATION_DLQ)
                await message.ack()
            finally:
                if req_token is not None:
                    request_id_var.reset(req_token)

        await topology.notification_queue.consume(on_message, no_ack=False)
        logger.info("Notification worker consuming from %s", topology.notification_queue.name)
        await asyncio.Future()
    finally:
        await connection.close()


if __name__ == "__main__":
    logging.basicConfig(level=settings.log_level)
    asyncio.run(run_notification_worker())
