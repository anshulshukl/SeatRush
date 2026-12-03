# ADR 001: PostgreSQL as Single Source of Truth

## Status
Accepted

## Context
During flash sales, thousands of concurrent requests contend for the same seats. A system could try to enforce seat exclusivity solely in Redis or solely in application memory, or inside PostgreSQL.

## Decision
PostgreSQL 16 is the **single source of truth** for seat availability, holds, bookings, payments, and outbox events. Correctness is enforced by:
1. Row-level locking (`SELECT ... FOR UPDATE`) or optimistic CAS (`version` column + retry) on `seats`.
2. Partial unique indexes:
   - `uq_bookings_confirmed_seat ON bookings (event_id, seat_id) WHERE status = 'CONFIRMED'`
   - `uq_holds_active_seat ON holds (event_id, seat_id) WHERE status = 'ACTIVE'`
   - `uq_payments_active_booking ON payments (booking_id) WHERE status IN ('INITIATED', 'SUCCEEDED')`

## Consequences
- **Pros**: ACID transactions guarantee zero double bookings and atomic state transitions across `holds`, `bookings`, `payments`, and `outbox_events`—even if Redis restarts, evicts keys, or goes offline.
- **Cons**: Single-primary PostgreSQL write throughput caps peak concurrent mutations on hot rows; mitigated by Redis fast-path hold filtering, read caching, rate limiting, and short lock durations (never holding DB locks across external payment calls).
