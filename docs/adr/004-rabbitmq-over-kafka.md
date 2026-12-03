# ADR 004: RabbitMQ Over Kafka for Payment & Notification Work Queues

## Status
Accepted

## Context
SeatRush needs an async message broker for payment processing (`payment.requested`) and email notifications (`booking.confirmed`, `booking.refunded`), with per-message ACKs, exponential backoff retries, and a dead-letter queue.

## Decision
Use **RabbitMQ** with durable topic/direct exchanges, `prefetch_count` QoS, manual per-message ACKs, tiered TTL dead-letter retry queues (`5s -> 15s -> 45s`), and explicit `payment.dlq` / `notification.dlq` queues.

## Consequences
- **Pros**: Native per-message ACK/nack semantics, flexible routing keys, built-in DLX/TTL retry topologies, and simple horizontal worker scaling without managing partition rebalancing or offset retention for work-queue items.
- **Cons**: Lower raw sequential log throughput than Kafka and no built-in infinite event replay log; acceptable here because PostgreSQL `outbox_events` and domain tables hold the durable audit history.
