# Chaos & Failure Testing

SeatRush verifies correctness under real infrastructure faults using [`scripts/chaos_test.py`](../scripts/chaos_test.py), which injects failures while `k6` load is actively running and runs [`scripts/verify_invariants.py`](../scripts/verify_invariants.py) after recovery.

## Failure Scenarios & Expected Behavior

| Scenario | Fault Injected | What Degrades | Invariants Preserved | Recovery Mechanism |
| --- | --- | --- | --- | --- |
| `kill_worker` | `docker compose kill -s SIGKILL payment-worker` mid-message | Async payment confirmations stall until worker restarts (~5s) | Zero double bookings; zero duplicate charges (`processed_messages` + `FOR UPDATE`) | RabbitMQ redelivers un-ACKed messages (`no_ack=False`); idempotent worker resumes safely |
| `restart_postgres` | `docker compose restart postgres` during load | API write requests fail transiently (`500`/`503`) during DB restart (~5s) | Zero partial transactions; zero double bookings; `Idempotency-Key` safe on retry | `pool_pre_ping=True` replaces dead sockets; outbox & workers resume from committed state |
| `stop_redis` | `docker compose stop redis` for 8s during load | Higher Postgres lock contention on holds; read cache falls back to `BYPASS`; per-process rate-limit fallback active | Zero double holds or double bookings (Postgres `FOR UPDATE` + `uq_holds_active_seat` stay enforced) | `HoldService` catches `RedisError` (`0.5s` timeout) and degrades to `postgres_fallback` |
| `delay_rabbitmq` | `docker compose pause rabbitmq` for 8s during load | Booking confirmations & notifications are delayed while broker is paused | `POST /bookings` remains available (`201 PENDING_PAYMENT`); zero lost events | `outbox_events` buffers messages in Postgres; `outbox_relay` drains backlog with `SKIP LOCKED` on unpause |

## Measured Chaos Run Status

- **Execution Status**: `not yet measured` (requires Docker Desktop + `k6` running locally).
- **Command to Run All Scenarios**:
  ```bash
  docker compose up -d --build
  python -m scripts.chaos_test --scenario all
  ```
