# ADR 003: Redis Hold Locks with Lua Atomicity and Fencing Tokens

## Status
Accepted

## Context
Using `SET NX` + `DEL` in Redis without fencing tokens is unsafe under GC pauses, network stalls, clock drift, and Redis restarts (see [`docs/redis-lock-safety.md`](../redis-lock-safety.md)). At the same time, letting 10,000 flash-sale hold requests hammer PostgreSQL `FOR UPDATE` directly wastes DB connections.

## Decision
Use Redis as a fast-path contention filter via two atomic Lua scripts:
1. `hold_acquire.lua`: `SET seat_hold:{event}:{seat} {user_id}:{hold_id} NX PX {ttl_ms}` + `INCR seat_fence:{event}:{seat}`.
2. `hold_release.lua`: Owner-checked `GET == expected_owner` before `DEL`.

Persist `fencing_token = max(redis_token, seat.last_fencing_token + 1)` in PostgreSQL, reject stale tokens on booking confirmation, run an independent DB `hold_sweeper`, and degrade to `postgres_fallback` on Redis errors.

## Consequences
- **Pros**: Absorbs hot-seat bursts in Redis while keeping PostgreSQL mathematically immune to slow-client race conditions and Redis outages.
- **Cons**: If an API process crashes in the tiny window between Redis `SET NX` and Postgres `COMMIT`, that seat is held in Redis until TTL expires.
