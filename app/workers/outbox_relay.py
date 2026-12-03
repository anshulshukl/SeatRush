import asyncio
import json
import logging
from datetime import UTC, datetime, timedelta

from aio_pika import DeliveryMode, Message
from aio_pika.abc import AbstractExchange
from prometheus_client import start_http_server
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.db import get_session_factory
from app.core.logging import configure_logging, request_id_var, set_request_id
from app.core.metrics import OUTBOX_PENDING_GAUGE
from app.core.rabbitmq import connect_rabbitmq, setup_rabbitmq_topology
from app.models import OutboxEvent

logger = logging.getLogger(__name__)
MAX_OUTBOX_PUBLISH_RETRIES = 10


async def relay_outbox_batch(
    session: AsyncSession,
    events_exchange: AbstractExchange,
    *,
    batch_size: int | None = None,
) -> int:
    """Claim pending outbox events via SKIP LOCKED and publish them to RabbitMQ."""
    now = datetime.now(UTC)
    limit = batch_size or settings.outbox_batch_size
    stmt = (
        select(OutboxEvent)
        .where(OutboxEvent.status == "PENDING", OutboxEvent.next_attempt_at <= now)
        .order_by(OutboxEvent.created_at.asc())
        .limit(limit)
        .with_for_update(skip_locked=True)
    )
    events = list((await session.execute(stmt)).scalars().all())
    if not events:
        return 0

    published_count = 0
    for event in events:
        headers = dict(event.headers or {})
        headers["event_type"] = event.event_type
        token = set_request_id(str(headers["request_id"])) if headers.get("request_id") else None
        message = Message(
            body=json.dumps(event.payload).encode("utf-8"),
            message_id=str(event.id),
            content_type="application/json",
            delivery_mode=DeliveryMode.PERSISTENT,
            headers=headers,
        )
        try:
            await events_exchange.publish(message, routing_key=event.routing_key, mandatory=False)
            event.status = "PUBLISHED"
            event.published_at = datetime.now(UTC)
            published_count += 1
        except Exception as exc:
            event.retry_count += 1
            if event.retry_count >= MAX_OUTBOX_PUBLISH_RETRIES:
                event.status = "FAILED"
                logger.error("Outbox event %s permanently failed publish: %s", event.id, exc)
            else:
                backoff_s = min(60, 2 ** min(event.retry_count, 6))
                event.next_attempt_at = datetime.now(UTC) + timedelta(seconds=backoff_s)
                logger.warning(
                    "Outbox publish retry %d for %s: %s",
                    event.retry_count,
                    event.id,
                    exc,
                )
        finally:
            if token is not None:
                request_id_var.reset(token)

    await session.commit()
    pending_count = (
        await session.execute(
            select(func.count()).select_from(OutboxEvent).where(OutboxEvent.status == "PENDING")
        )
    ).scalar_one()
    OUTBOX_PENDING_GAUGE.set(pending_count)
    return published_count


async def run_outbox_relay_loop() -> None:
    """Daemon loop relaying transactional outbox events to RabbitMQ with publisher confirms."""
    configure_logging(service_name="outbox-relay", level=settings.log_level)
    start_http_server(settings.metrics_port)
    session_factory = get_session_factory()
    connection = await connect_rabbitmq(settings.rabbitmq_url)
    try:
        channel = await connection.channel(publisher_confirms=True)
        topology = await setup_rabbitmq_topology(
            channel, retry_delays_ms=settings.payment_retry_delays_ms
        )
        logger.info("Outbox relay started")
        while True:
            try:
                async with session_factory() as session:
                    count = await relay_outbox_batch(session, topology.events_exchange)
                    if count > 0:
                        logger.info("Relayed %d outbox events", count)
                        continue
            except Exception:
                logger.exception("Error in outbox relay iteration")
            await asyncio.sleep(settings.outbox_poll_interval_seconds)
    finally:
        await connection.close()


if __name__ == "__main__":
    logging.basicConfig(level=settings.log_level)
    asyncio.run(run_outbox_relay_loop())
