# SeatRush

High-concurrency ticket and seat booking backend engineered for correctness under flash-sale contention, worker crashes, network retries, and cache outages.

## Problem & Non-Negotiable Invariants

During flash sales (concerts, movies, rail departures), thousands of clients compete for the same seats at the exact same millisecond while external payment gateways introduce variable latency, transient failures, and late webhooks.

SeatRush enforces four strict invariants:
1. **No Double Booking**: A `(event_id, seat_id)` pair is never `CONFIRMED` for two users.
2. **No Unbacked Charges**: A user is never charged (`SUCCEEDED`) without either a `CONFIRMED` booking or an automatic compensating `REFUNDED` payment.
3. **Idempotent Retries**: Repeating `POST /bookings` with the same `Idempotency-Key` or redelivering a RabbitMQ message never creates a duplicate booking, charge, or notification.
4. **PostgreSQL as Source of Truth**: Redis accelerates holds, read caching, and rate limiting, but PostgreSQL enforces all invariants—even during a complete Redis outage.

---

## Architecture

```mermaid
flowchart LR
    Client["Client / k6"] --> API["FastAPI API<br/>(Observability + Load Shed + Lua Rate Limit)"]

    API -->|"Lua Hold / Read Cache / Rate Limit"| Redis[("Redis 7")]
    API -->|"ACID Tx: holds + bookings + outbox + idempotency"| PG[("PostgreSQL 16<br/>Source of Truth")]

    Sweeper["Hold Sweeper"] -->|"Expire stale holds"| PG
    Relay["Outbox Relay<br/>(SKIP LOCKED)"] -->|"Poll PENDING"| PG
    Relay -->|"Publisher Confirms"| RMQ["RabbitMQ<br/>(Topic + TTL Retry + DLQ)"]

    RMQ --> PayWorker["Payment Worker<br/>(Simulated Gateway)"]
    PayWorker -->|"Confirm / Refund / Release"| PG
    RMQ --> NotifWorker["Notification Worker<br/>(Mock Email)"]
    NotifWorker --> PG

    Prom["Prometheus"] --> API
    Prom --> PayWorker
    Grafana["Grafana"] --> Prom
```

### Booking & Async Payment Sequence

```mermaid
sequenceDiagram
    actor User
    participant API as FastAPI API
    participant Redis as Redis 7
    participant PG as PostgreSQL 16
    participant Relay as Outbox Relay
    participant RMQ as RabbitMQ
    participant Pay as Payment Worker

    User->>API: POST /events/{e}/seats/{s}/hold
    API->>Redis: EVAL hold_acquire.lua (SET NX PX + INCR)
    API->>PG: SELECT seat FOR UPDATE + INSERT hold (fencing_token)
    API-->>User: 201 Hold (hold_id, fencing_token, expires_at)

    User->>API: POST /bookings (Idempotency-Key, hold_id, fencing_token)
    API->>PG: ACID Tx: idempotency_keys + Booking(PENDING_PAYMENT) + Payment(INITIATED) + OutboxEvent(payment.requested)
    API-->>User: 201 Booking (PENDING_PAYMENT)

    Relay->>PG: SELECT ... FOR UPDATE SKIP LOCKED
    Relay->>RMQ: Publish payment.requested (persistent + confirms)

    RMQ->>Pay: Deliver payment.requested
    Note over Pay: External gateway call (no DB lock held)
    alt Hold still active & valid
        Pay->>PG: Confirm Booking/Hold/Seat + Outbox(booking.confirmed)
    else Hold expired or seat lost
        Pay->>Pay: Compensating gateway.refund()
        Pay->>PG: Payment(REFUNDED) + Booking(EXPIRED) + Outbox(booking.refunded)
    end
```

---

## 5-Command Quickstart

```bash
git clone https://github.com/anshulshukl/SeatRush.git && cd SeatRush
docker compose up -d --build
curl http://localhost:8000/health
pytest tests/unit tests/concurrency tests/integration -v
k6 run k6/smoke.js && python -m scripts.verify_invariants
```

- **Interactive Web UI**: `http://localhost:8000/`
- **API Docs**: `http://localhost:8000/docs`
- **Prometheus**: `http://localhost:9090` | **Grafana**: `http://localhost:3000` (`admin` / `admin`)
- **RabbitMQ Management**: `http://localhost:15672` (`seatrush` / `seatrush`)

---

## Benchmark Results

All benchmark figures come exclusively from real `k6 --summary-export` runs in `/benchmarks` verified by `scripts/verify_invariants.py`. Re-run locally with `python -m scripts.run_benchmarks --execute` (see [`benchmarks/RESULTS.md`](benchmarks/RESULTS.md)).

| Run | Configuration | RPS | p50 (ms) | p95 (ms) | p99 (ms) | Error % | Conflict % |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `browse_cache_on` | Read-heavy, Redis cache ON | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured |
| `browse_cache_off` | Read-heavy, Redis cache OFF | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured |
| `browse_no_seat_index` | Read-heavy, `ix_seats_event_status` dropped | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured |
| `flash_sale_pessimistic` | 100 VUs / 10 hot seats (`FOR UPDATE`) | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured |
| `flash_sale_optimistic` | 100 VUs / 10 hot seats (`version` + retry) | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured |
| `mixed_pool_10` | Mixed traffic (`DB_POOL_SIZE=10`) | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured |
| `mixed_pool_40` | Mixed traffic (`DB_POOL_SIZE=40`) | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured |
| `spike_flash_protection` | Spike `5 -> 150 -> 5` VUs | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured |

---

## Trade-offs & Known Limitations

- **Single-Region Primary PostgreSQL**: Strong consistency without distributed consensus overhead, at the cost of single-writer vertical scaling on PostgreSQL (`FOR UPDATE` row contention on ultra-hot seats).
- **Polling Outbox Relay**: Simpler and easier to operate than Debezium CDC, adding ~100ms polling latency before RabbitMQ dispatch.
- **Per-Process Load Shedding & Fallback Rate Limiter**: During a Redis outage, rate limits fall back per API instance (`InMemoryFallbackLimiter`), meaning aggregate rate limits scale with replica count until Redis recovers.
- **Simulated Payment Gateway**: Models random latency, transient timeouts, card declines, and late webhooks without live PSP PCI integrations.

---

## Architecture Decision Records & Deep-Dive Docs

- [ADR 001: PostgreSQL as Single Source of Truth](docs/adr/001-postgres-as-source-of-truth.md)
- [ADR 002: Transactional Outbox Pattern](docs/adr/002-transactional-outbox-pattern.md)
- [ADR 003: Redis Holds & Fencing Tokens](docs/adr/003-redis-fencing-token-holds.md)
- [ADR 004: RabbitMQ Over Kafka](docs/adr/004-rabbitmq-over-kafka.md)
- [Redis Lock Safety Analysis](docs/redis-lock-safety.md)
- [Rate Limiting Algorithm Comparison](docs/rate-limiting-comparison.md)
- [Chaos & Failure Testing](docs/chaos-testing.md)
