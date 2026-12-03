from dataclasses import dataclass

import aio_pika
from aio_pika import ExchangeType
from aio_pika.abc import AbstractChannel, AbstractExchange, AbstractQueue

EVENTS_EXCHANGE = "seatrush.events"
RETRY_EXCHANGE = "seatrush.retry"
DLX_EXCHANGE = "seatrush.dlx"

PAYMENT_QUEUE = "payment.requested.q"
PAYMENT_DLQ = "payment.dlq"
NOTIFICATION_QUEUE = "notification.events.q"
NOTIFICATION_DLQ = "notification.dlq"


@dataclass
class RabbitMQTopology:
    events_exchange: AbstractExchange
    retry_exchange: AbstractExchange
    dlx_exchange: AbstractExchange
    payment_queue: AbstractQueue
    payment_dlq: AbstractQueue
    notification_queue: AbstractQueue
    notification_dlq: AbstractQueue


async def setup_rabbitmq_topology(
    channel: AbstractChannel,
    *,
    retry_delays_ms: tuple[int, ...] = (5000, 15000, 45000),
) -> RabbitMQTopology:
    """Declare durable exchanges, queues, TTL retry queues, and dead-letter queues."""
    events_exchange = await channel.declare_exchange(
        EVENTS_EXCHANGE, ExchangeType.TOPIC, durable=True
    )
    retry_exchange = await channel.declare_exchange(
        RETRY_EXCHANGE, ExchangeType.DIRECT, durable=True
    )
    dlx_exchange = await channel.declare_exchange(
        DLX_EXCHANGE, ExchangeType.DIRECT, durable=True
    )

    payment_queue = await channel.declare_queue(PAYMENT_QUEUE, durable=True)
    await payment_queue.bind(events_exchange, routing_key="payment.requested")

    for idx, ttl_ms in enumerate(retry_delays_ms, start=1):
        retry_queue = await channel.declare_queue(
            f"payment.retry.{idx}",
            durable=True,
            arguments={
                "x-message-ttl": ttl_ms,
                "x-dead-letter-exchange": EVENTS_EXCHANGE,
                "x-dead-letter-routing-key": "payment.requested",
            },
        )
        await retry_queue.bind(retry_exchange, routing_key=f"payment.retry.{idx}")

    payment_dlq = await channel.declare_queue(PAYMENT_DLQ, durable=True)
    await payment_dlq.bind(dlx_exchange, routing_key=PAYMENT_DLQ)

    notification_queue = await channel.declare_queue(NOTIFICATION_QUEUE, durable=True)
    await notification_queue.bind(events_exchange, routing_key="booking.confirmed")
    await notification_queue.bind(events_exchange, routing_key="booking.refunded")

    notification_dlq = await channel.declare_queue(NOTIFICATION_DLQ, durable=True)
    await notification_dlq.bind(dlx_exchange, routing_key=NOTIFICATION_DLQ)

    return RabbitMQTopology(
        events_exchange=events_exchange,
        retry_exchange=retry_exchange,
        dlx_exchange=dlx_exchange,
        payment_queue=payment_queue,
        payment_dlq=payment_dlq,
        notification_queue=notification_queue,
        notification_dlq=notification_dlq,
    )


async def connect_rabbitmq(url: str) -> aio_pika.abc.AbstractRobustConnection:
    """Open a robust RabbitMQ connection with automatic reconnect."""
    return await aio_pika.connect_robust(url, timeout=15)
