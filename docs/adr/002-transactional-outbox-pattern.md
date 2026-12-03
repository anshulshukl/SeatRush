# ADR 002: Transactional Outbox Pattern for Async Payments

## Status
Accepted

## Context
When `POST /bookings` creates a `PENDING_PAYMENT` booking, it must publish a `payment.requested` event to RabbitMQ. Directly writing to PostgreSQL and then calling `channel.basic_publish()` (dual write) has two fatal failure modes:
1. DB commits, then process crashes or RabbitMQ is unreachable -> payment is never processed (stuck booking).
2. Publish happens before DB commit, and DB rolls back -> worker charges a user for a non-existent booking.

## Decision
Persist domain state (`bookings`, `payments`, `idempotency_keys`) and an `outbox_events` row in the **same PostgreSQL ACID transaction**. A separate `outbox_relay` worker polls `outbox_events` using `SELECT ... FOR UPDATE SKIP LOCKED` and publishes to RabbitMQ with publisher confirms.

## Consequences
- **Pros**: Guarantees at-least-once event publishing without distributed 2PC/XA transactions; `POST /bookings` stays available even during temporary RabbitMQ outages.
- **Cons**: Introduces small relay polling latency (`~100ms` default) and requires idempotent consumers (`processed_messages`) because at-least-once delivery can redeliver events.
