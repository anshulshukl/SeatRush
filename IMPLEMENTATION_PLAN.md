# SeatRush — Implementation Plan

## 1. Overview & Non-Negotiable Invariants

**SeatRush** is a high-concurrency ticket/seat booking backend designed to remain strictly correct under flash-sale contention, network retries, worker crashes, and cache outages.

### Core Workflow
1. **Browse**: Users view events (concerts, movies, trains) and available seats.
2. **Hold (5 min TTL)**: Users temporarily hold one or more seats while checking out.
3. **Book & Pay (Async)**: Users submit `POST /bookings` with an `Idempotency-Key`. Payment is processed asynchronously via RabbitMQ and a simulated payment gateway (with variable latency, failures, and late webhooks).
4. **Confirm & Notify**: Successful payment before hold expiry confirms the booking and dispatches a notification; late or failed payments release seats or issue automatic refunds.

### Non-Negotiable Invariants
1. **No Double Booking**: A `(event_id, seat_id)` pair is never `CONFIRMED` for two users.
2. **No Unbacked Charges**: A user is never charged (`SUCCEEDED` payment) without either a `CONFIRMED` booking or an automatic compensating `REFUNDED` payment.
3. **Idempotent Retries**: Retrying the same API call or redelivering the same queue message never creates a duplicate booking, payment, or notification.
4. **Postgres as Source of Truth**: PostgreSQL enforces all correctness invariants; Redis is strictly an optimization (fast hold contention filter, read cache, rate limiter) and never the sole correctness guard.

---

## 2. Tech Stack & Implementation Principles

- **Language / Runtime**: Python 3.11 (containerized); local dev notes in Section 7.
- **API**: FastAPI (async), Uvicorn, Pydantic v2.
- **Database**: PostgreSQL 16, SQLAlchemy 2 (async) + `asyncpg`, Alembic migrations.
- **Cache / Rate Limiting / Ephemeral Locks**: Redis 7 (`redis.asyncio`) with hand-written Lua scripts.
- **Messaging**: RabbitMQ 3 (`aio-pika`) with topic exchanges, manual ACKs, publisher confirms, retry queues (TTL + DLX), and DLQ.
- **Observability**: Structured JSON logs (`X-Request-ID` / correlation IDs), `prometheus-client` metrics, Prometheus + Grafana config in `/infra`.
- **Testing & Load**: `pytest`, `pytest-asyncio`, `testcontainers`, `k6`, `ruff`, `mypy`.
- **Design Principle**: Explicit, readable Python and SQL over opaque helper libraries—all locking, fencing tokens, retry loops, outbox relay, and rate-limit Lua scripts are implemented directly.

---

## 3. System Architecture

```mermaid
flowchart LR
    Client["Client / k6"] --> API["FastAPI Service<br/>(Rate Limit + Load Shed + API)"]

    API -->|"Read cache / Hold Lua / Rate limit Lua"| Redis[("Redis 7")]
    API -->|"ACID Tx: holds + bookings + outbox + idempotency"| PG[("PostgreSQL 16<br/>Source of Truth")]

    Sweeper["Hold Reconciliation Sweeper"] -->|"Expire stale holds"| PG
    Relay["Outbox Relay Worker<br/>(SKIP LOCKED)"] -->|"Poll unpublished"| PG
    Relay -->|"Publish + Confirms"| RMQ["RabbitMQ<br/>(Topic Exchange + Retry + DLQ)"]

    RMQ --> PayWorker["Payment Worker<br/>(Simulated Gateway)"]
    PayWorker -->|"Confirm / Refund / Release"| PG
    PayWorker -->|"Emit booking.confirmed / refunded"| PG

    RMQ --> NotifWorker["Notification Worker<br/>(Mock Email)"]
    NotifWorker -->|"Idempotent delivery log"| PG

    Prom["Prometheus"] -->|"Scrape /metrics"| API
    Prom -->|"Scrape /metrics"| PayWorker
    Grafana["Grafana"] --> Prom
```

### Component Responsibilities
| Component | Responsibility | Failure Behavior |
| --- | --- | --- |
| **API (`app/api`)** | Browse events/seats, acquire/release holds, submit idempotent bookings, enforce rate limits & load shedding | Degrades to Postgres-only locking if Redis is down; sheds excess load with `503` |
| **Hold Sweeper (`app/workers/sweeper.py`)** | Periodically marks expired `ACTIVE` holds as `EXPIRED`, frees seats, cancels unconfirmed `PENDING_PAYMENT` bookings | Idempotent periodic loop; catches up automatically after restart |
| **Outbox Relay (`app/workers/outbox_relay.py`)** | Polls `outbox_events` with `SELECT ... FOR UPDATE SKIP LOCKED`, publishes to RabbitMQ with publisher confirms | At-least-once publishing; restarts safely from Postgres state |
| **Payment Worker (`app/workers/payment_worker.py`)** | Consumes payment commands, simulates gateway latency/failures/late webhooks, confirms booking or issues compensating refund | Manual ACK, idempotent by `payment_id`/`booking_id`, exponential backoff via TTL retry queues -> DLQ |
| **Notification Worker (`app/workers/notification_worker.py`)** | Consumes `booking.confirmed` and `booking.refunded` events, logs/stores mock email delivery | Idempotent consumer deduplication; retries then DLQ |

---

## 4. Database Schema (PostgreSQL 16)

### Core Tables (Phase 1)
1. **`users`**
   - `id` (`UUID` PK)
   - `email` (`TEXT` NOT NULL UNIQUE)
   - `name` (`TEXT` NOT NULL)
   - `created_at` (`TIMESTAMPTZ` NOT NULL DEFAULT `now()`)

2. **`events`**
   - `id` (`UUID` PK)
   - `title` (`TEXT` NOT NULL)
   - `category` (`TEXT` NOT NULL — `concert` | `movie` | `train`)
   - `venue` (`TEXT` NOT NULL)
   - `starts_at` (`TIMESTAMPTZ` NOT NULL)
   - `total_seats` (`INT` NOT NULL)
   - `created_at` (`TIMESTAMPTZ` NOT NULL DEFAULT `now()`)
   - Index: `(starts_at)`

3. **`seats`**
   - `id` (`UUID` PK)
   - `event_id` (`UUID` FK -> `events.id` ON DELETE CASCADE)
   - `section` (`TEXT` NOT NULL)
   - `row_label` (`TEXT` NOT NULL)
   - `seat_number` (`TEXT` NOT NULL)
   - `price_cents` (`INT` NOT NULL CHECK `price_cents > 0`)
   - `status` (`TEXT` NOT NULL DEFAULT `'AVAILABLE'` — `AVAILABLE` | `HELD` | `BOOKED`)
   - `version` (`INT` NOT NULL DEFAULT `1`) — used by optimistic concurrency control
   - `last_fencing_token` (`BIGINT` NOT NULL DEFAULT `0`) — rejects stale hold/confirm operations
   - Constraints / Indexes:
     - `UNIQUE (event_id, section, row_label, seat_number)`
     - Index `(event_id, status)` for fast available-seat queries

4. **`holds`**
   - `id` (`UUID` PK)
   - `event_id` (`UUID` FK -> `events.id`)
   - `seat_id` (`UUID` FK -> `seats.id`)
   - `user_id` (`UUID` FK -> `users.id`)
   - `fencing_token` (`BIGINT` NOT NULL)
   - `status` (`TEXT` NOT NULL — `ACTIVE` | `CONFIRMED` | `EXPIRED` | `RELEASED`)
   - `expires_at` (`TIMESTAMPTZ` NOT NULL)
   - `created_at` (`TIMESTAMPTZ` NOT NULL DEFAULT `now()`)
   - `released_at` (`TIMESTAMPTZ` NULL)
   - Constraints / Indexes:
     - Partial unique index `uq_holds_active_seat ON holds (event_id, seat_id) WHERE status = 'ACTIVE'`
     - Index `(status, expires_at)` for sweeper scans
     - Index `(user_id, status)`

5. **`bookings`**
   - `id` (`UUID` PK)
   - `user_id` (`UUID` FK -> `users.id`)
   - `event_id` (`UUID` FK -> `events.id`)
   - `seat_id` (`UUID` FK -> `seats.id`)
   - `hold_id` (`UUID` NULL FK -> `holds.id`)
   - `status` (`TEXT` NOT NULL — `PENDING_PAYMENT` | `CONFIRMED` | `FAILED` | `EXPIRED` | `CANCELLED`)
   - `amount_cents` (`INT` NOT NULL)
   - `fencing_token` (`BIGINT` NULL)
   - `idempotency_key` (`TEXT` NULL)
   - `created_at` (`TIMESTAMPTZ` NOT NULL DEFAULT `now()`)
   - `updated_at` (`TIMESTAMPTZ` NOT NULL DEFAULT `now()`)
   - `confirmed_at` (`TIMESTAMPTZ` NULL)
   - Constraints / Indexes:
     - **Required partial unique index**: `uq_bookings_confirmed_seat ON bookings (event_id, seat_id) WHERE status = 'CONFIRMED'`
     - Partial unique index `uq_bookings_user_idempotency ON bookings (user_id, idempotency_key) WHERE idempotency_key IS NOT NULL`
     - Index `(event_id, seat_id, status)` and `(user_id, created_at DESC)`

6. **`payments`**
   - `id` (`UUID` PK)
   - `booking_id` (`UUID` NOT NULL FK -> `bookings.id`)
   - `user_id` (`UUID` NOT NULL FK -> `users.id`)
   - `amount_cents` (`INT` NOT NULL CHECK `amount_cents > 0`)
   - `status` (`TEXT` NOT NULL — `INITIATED` | `SUCCEEDED` | `FAILED` | `REFUNDED`)
   - `gateway_ref` (`TEXT` NULL)
   - `refund_reason` (`TEXT` NULL)
   - `idempotency_key` (`TEXT` NOT NULL UNIQUE)
   - `created_at` (`TIMESTAMPTZ` NOT NULL DEFAULT `now()`)
   - `updated_at` (`TIMESTAMPTZ` NOT NULL DEFAULT `now()`)
   - Constraints / Indexes:
     - Partial unique index `uq_payments_active_booking ON payments (booking_id) WHERE status IN ('INITIATED', 'SUCCEEDED')`

7. **`outbox_events`**
   - `id` (`UUID` PK)
   - `aggregate_type` (`TEXT` NOT NULL — e.g. `booking`)
   - `aggregate_id` (`UUID` NOT NULL)
   - `event_type` (`TEXT` NOT NULL — e.g. `payment.requested`, `booking.confirmed`, `booking.refunded`)
   - `routing_key` (`TEXT` NOT NULL)
   - `payload` (`JSONB` NOT NULL)
   - `headers` (`JSONB` NOT NULL DEFAULT `'{}'`) — stores `request_id` / trace context
   - `status` (`TEXT` NOT NULL DEFAULT `'PENDING'` — `PENDING` | `PUBLISHED` | `FAILED`)
   - `retry_count` (`INT` NOT NULL DEFAULT `0`)
   - `next_attempt_at` (`TIMESTAMPTZ` NOT NULL DEFAULT `now()`)
   - `created_at` (`TIMESTAMPTZ` NOT NULL DEFAULT `now()`)
   - `published_at` (`TIMESTAMPTZ` NULL)
   - Index: `(status, next_attempt_at, created_at) WHERE status = 'PENDING'`

### Additional Supporting Tables (Phase 4)
8. **`idempotency_keys`** (for `POST /bookings` HTTP response replay)
   - `id` (`UUID` PK)
   - `user_id` (`UUID` NOT NULL)
   - `endpoint` (`TEXT` NOT NULL)
   - `idempotency_key` (`TEXT` NOT NULL)
   - `request_hash` (`TEXT` NOT NULL) — detects conflicting payloads under the same key (`422`/`409`)
   - `status` (`TEXT` NOT NULL — `IN_PROGRESS` | `COMPLETED`)
   - `response_status` (`INT` NULL)
   - `response_body` (`JSONB` NULL)
   - `created_at` (`TIMESTAMPTZ` NOT NULL DEFAULT `now()`)
   - `expires_at` (`TIMESTAMPTZ` NOT NULL)
   - `UNIQUE (user_id, endpoint, idempotency_key)`

9. **`processed_messages`** & **`notifications`**
   - `processed_messages (message_id TEXT PK, consumer_name TEXT, processed_at TIMESTAMPTZ)` for strict idempotent RabbitMQ consumption.
   - `notifications (id UUID PK, booking_id UUID, user_id UUID, event_type TEXT, recipient_email TEXT, status TEXT, created_at TIMESTAMPTZ)` for verifying mock email delivery in tests.

---

## 5. Repository Layout

```text
seatrush/
├── alembic/
│   ├── versions/
│   └── env.py
├── app/
│   ├── api/                # FastAPI routers (events, holds, bookings, health)
│   ├── core/               # Config, logging, metrics, middleware, db/redis/rmq clients
│   ├── models/             # SQLAlchemy 2 declarative models
│   ├── schemas/            # Pydantic request/response DTOs
│   ├── services/           # Booking strategies (naive/pessimistic/optimistic), holds, payments, idempotency
│   ├── lua/                # Redis Lua scripts (hold_acquire, hold_release, token_bucket, sliding_window)
│   └── workers/            # outbox_relay, payment_worker, notification_worker, hold_sweeper
├── benchmarks/             # Raw k6 JSON outputs + generated comparison tables (never fabricated)
├── docs/
│   ├── adr/                # Architecture Decision Records
│   └── redis-lock-safety.md
├── infra/                  # Prometheus & Grafana configs
├── k6/                     # k6 load test scripts (browse, flash_sale, mixed, spike, smoke)
├── scripts/                # seed.py, verify_invariants.py, chaos_*.sh/.ps1
├── tests/
│   ├── unit/
│   ├── integration/        # testcontainers (Postgres, Redis, RabbitMQ)
│   └── concurrency/        # asyncio parallel contention tests
├── .github/workflows/ci.yml
├── docker-compose.yml
├── Dockerfile
├── pyproject.toml
├── IMPLEMENTATION_PLAN.md
└── README.md
```

---

## 6. Phased Execution Plan

Each phase ends with running tests, summarizing results, listing open issues, and pausing for review.

### Phase 1 — Schema & Deliberately Broken Version
- **Deliverables**:
  - Initialize git repository, `pyproject.toml` (`ruff`, `mypy`, `pytest`), `Dockerfile`, `docker-compose.yml` (`postgres`, `redis`, `rabbitmq`, `api`), Alembic setup, and seed script (`scripts/seed.py`).
  - SQLAlchemy models + Alembic migration `001_initial_schema` for the 7 core tables (`users`, `events`, `seats`, `holds`, `bookings`, `payments`, `outbox_events`) with all required indexes and partial unique constraints (`uq_bookings_confirmed_seat`, `uq_holds_active_seat`).
  - Browse endpoints (`GET /events`, `GET /events/{id}/seats`) and a **naive read-then-write** booking endpoint (`BOOKING_STRATEGY=naive`): reads `seat.status == 'AVAILABLE'`, yields briefly (`await asyncio.sleep(...)` or performs payment simulation step), updates `seats` and inserts `bookings`.
  - Concurrency test (`tests/concurrency/test_naive_double_booking.py`) launching parallel `asyncio` clients against the same seat to **reproduce the race condition** (multiple clients passing the availability check -> duplicate `PENDING_PAYMENT` bookings / unhandled `IntegrityError` 500s on `CONFIRMED` insert, proving why read-then-write fails).
- **Exit Criteria**: `001_initial_schema` applies cleanly; concurrency test reliably reproduces the naive failure case.

### Phase 2 — Correctness in Postgres
- **Deliverables**:
  - Strategy pattern (`BOOKING_STRATEGY=naive|pessimistic|optimistic`) behind a clean booking service interface:
    - **Pessimistic**: `SELECT ... FROM seats WHERE id = :id FOR UPDATE` (ordered by `seat_id` when booking multiple seats to avoid deadlocks), checks `status == 'AVAILABLE'`, updates `seats` and inserts `bookings`.
    - **Optimistic**: Reads `seat` + `version`, updates `UPDATE seats SET status = 'BOOKED', version = version + 1 WHERE id = :id AND version = :expected_version AND status = 'AVAILABLE'`, retries `StaleData` / 0-row updates up to `MAX_RETRIES` with exponential backoff + jitter before returning `409 Conflict`.
  - Concurrency test (`tests/concurrency/test_postgres_booking_correctness.py`): **1,000 concurrent requests for 50 seats** -> asserts **exactly 50 confirmed bookings, 0 double bookings, 950 clean conflicts**, run across repeated iterations for both `pessimistic` and `optimistic`.
- **Exit Criteria**: Both strategies pass repeated 1,000-vs-50 concurrency runs with zero invariant violations.

### Phase 3 — Redis Seat Holds & Fencing Tokens
- **Deliverables**:
  - Endpoints: `POST /events/{id}/seats/{seat_id}/hold`, `DELETE /holds/{hold_id}` (and hold-backed `POST /bookings`).
  - Redis Lua scripts:
    - `hold_acquire.lua`: Atomically increments monotonic fencing counter (`INCR seat_fence:{event}:{seat}`), checks `SET hold:{event}:{seat} <user_id>:<token> NX PX <ttl_ms>`, returns `{acquired, token, ttl_ms}`.
    - `hold_release.lua`: Atomically verifies owner/token prefix matches (`GET == expected_value`) before `DEL`, preventing User B from releasing User A's hold after expiry.
  - Postgres integration: Hold creation also persists `holds` row (`status='ACTIVE'`, `fencing_token`, `expires_at = now() + 5m`) and marks `seats.status = 'HELD'`, `seats.last_fencing_token = token`. Confirmation verifies `hold.status == 'ACTIVE'`, `hold.expires_at > now()`, and `hold.fencing_token >= seat.last_fencing_token`.
  - Reconciliation sweeper (`app/workers/hold_sweeper.py`): Periodically expires timed-out DB holds and resets `seats.status = 'AVAILABLE'` even if Redis keys expired silently or Redis restarted.
  - **Redis Outage Fallback**: If Redis throws `ConnectionError`/`TimeoutError`, API catches it, increments outage metric, and falls back to Postgres `FOR UPDATE` + `uq_holds_active_seat` + DB sequence fencing token (never fails open).
  - Documentation: `docs/redis-lock-safety.md` explaining GC pauses, clock drift, failover loss of Redis locks, and what our fencing token + Postgres guard guarantees vs does not guarantee.
- **Exit Criteria**: Tests prove expired/stale fencing tokens cannot confirm, owner check blocks foreign release, sweeper cleans expired DB holds, and killing/disabling Redis preserves 0 double bookings.

### Phase 4 — Async Payments, RabbitMQ & Transactional Outbox
- **Deliverables**:
  - Alembic migration `002_idempotency_and_workers` (`idempotency_keys`, `processed_messages`, `notifications`).
  - `POST /bookings` requires `Idempotency-Key` header:
    - Inserts `IN_PROGRESS` key row (handling concurrent identical requests cleanly with `409 Conflict` or brief wait), validates payload SHA-256 hash (`422` on mismatch), stores final HTTP status & JSON body for exact replay.
    - Same ACID transaction creates `bookings (PENDING_PAYMENT)`, `payments (INITIATED)`, and `outbox_events (payment.requested)`.
  - `outbox_relay.py`: Polls `outbox_events` with `FOR UPDATE SKIP LOCKED`, publishes to RabbitMQ `seatrush.events` topic exchange using publisher confirms, updates `status = 'PUBLISHED'`.
  - `payment_worker.py`:
    - Simulated payment gateway with configurable latency, random failure rate, and late-webhook simulation (`PAYMENT_GATEWAY_DELAY_MS`, `PAYMENT_FAILURE_RATE`, `LATE_WEBHOOK_RATE`).
    - Manual ACK, idempotent message deduplication (`processed_messages` + `payments.idempotency_key`), TTL-based exponential backoff retry queues (`5s -> 15s -> 45s`) -> `payment.dlq`.
    - **Compensating actions**:
      - Payment succeeds & hold still valid -> confirm `bookings`, `holds`, `seats`, insert `outbox_events (booking.confirmed)`.
      - Payment succeeds **after** hold expired / seat lost -> mark `bookings` `EXPIRED`, record compensating `REFUNDED` payment (`refund_reason = 'HOLD_EXPIRED'`), insert `outbox_events (booking.refunded)`.
      - Payment fails -> mark `payments` `FAILED`, `bookings` `FAILED`, release `holds` & `seats` back to `AVAILABLE`.
  - `notification_worker.py`: Consumes `booking.confirmed` & `booking.refunded` idempotently and writes to `notifications`.
- **Exit Criteria**: Integration tests verify idempotency replay, duplicate RabbitMQ deliveries, late payment auto-refund, payment failure seat release, and DLQ routing on poison messages.

### Phase 5 — Rate Limiting & Flash-Sale Protection
- **Deliverables**:
  - Hand-written Redis Lua scripts (`app/lua/token_bucket.lua`, `app/lua/sliding_window.lua`) selectable via `RATE_LIMIT_ALGORITHM=token_bucket|sliding_window`.
  - Dual keying: per-IP and per-`user_id`, per-endpoint tiers (`browse`, `hold`, `book`), returning `429 Too Many Requests` with `Retry-After` and `X-RateLimit-*` headers.
  - Global load-shedding middleware monitoring active in-flight requests / DB pool pressure, returning `503 Service Unavailable` + `Retry-After` when saturated.
  - Redis outage fallback for rate limiting (in-process fallback or documented bypass with load-shed still active).
  - Unit & integration tests comparing burst handling of Token Bucket vs Sliding Window.
- **Exit Criteria**: Burst tests confirm accurate `429` + `Retry-After`, tiered endpoint limits, and `503` load-shedding under artificial saturation.

### Phase 6 — Observability
- **Deliverables**:
  - Structured JSON logger (`app/core/logging.py`) propagating `request_id` (`X-Request-ID`) through FastAPI middleware -> `outbox_events.headers` -> RabbitMQ message headers -> workers.
  - Prometheus metrics (`app/core/metrics.py`) exposed on `/metrics` (API & workers):
    - `http_requests_total`, `http_request_duration_seconds`
    - `seatrush_holds_total{outcome=acquired|conflict|expired|redis_fallback}`
    - `seatrush_bookings_total{outcome=confirmed|failed|refunded}`
    - `seatrush_outbox_pending`, `seatrush_rabbitmq_queue_depth`
    - `seatrush_worker_retries_total`, `seatrush_dlq_messages_total`
    - `seatrush_rate_limit_rejections_total`, `seatrush_load_shed_total`
  - `/infra/prometheus.yml` and `/infra/grafana-dashboard.json` wired into `docker-compose.yml`.
- **Exit Criteria**: `/metrics` exports all required series; JSON logs include `request_id` across API and workers.

### Phase 7 — Load Testing (`k6`) & Benchmarking
- **Deliverables**:
  - `k6/` scripts:
    - `browse.js` (read-heavy catalog/seat browsing)
    - `flash_sale.js` (high VU contention on a small pool of hot seats)
    - `mixed.js` (browse + hold + book + occasional release/retry)
    - `spike.js` (sudden traffic surge)
  - `scripts/verify_invariants.py`: Queries Postgres after every run to verify Invariants 1–3 (0 double bookings, 0 unbacked succeeded payments, 0 duplicate active holds, 0 orphaned `PENDING_PAYMENT` bookings after drain) and exits non-zero on any failure.
  - Benchmark matrix runs recording **real measured numbers** (RPS, p50/p95/p99, error %, conflict %) across:
    - Pessimistic vs Optimistic locking
    - Redis seat read-cache ON vs OFF
    - DB connection pool size variants
    - Index impact comparison
  - Raw JSON outputs saved under `/benchmarks` with exact hardware/OS/Docker config recorded. Unrun metrics stay marked `"not yet measured"`.
- **Exit Criteria**: All 4 k6 scenarios run end-to-end, `verify_invariants.py` passes after every run, and `/benchmarks` contains real reproducible artifacts.

### Phase 8 — Chaos & Failure Testing
- **Deliverables**:
  - Automated chaos scripts (`scripts/chaos_*.py` or `.ps1`/`.sh`) executed while `k6` load is running:
    1. `kill -9` `payment-worker` mid-message
    2. Restart `postgres` container
    3. Stop `redis` container (verify graceful Postgres fallback)
    4. Pause/throttle `rabbitmq` container (verify outbox buffering & recovery)
  - Post-recovery invariant check via `verify_invariants.py` and documented degradation/recovery findings.
- **Exit Criteria**: All 4 chaos scenarios execute cleanly and Postgres invariants hold 100% after recovery.

### Phase 9 — Documentation, ADRs & CI Polish
- **Deliverables**:
  - `README.md`: Problem statement, Mermaid system architecture & booking/payment sequence diagrams, <=5-command quickstart, measured benchmark table (reproducible from repo), trade-offs, known limitations.
  - `/docs/adr/`:
    - `001-postgres-as-source-of-truth.md`
    - `002-transactional-outbox-pattern.md`
    - `003-redis-fencing-token-holds.md`
    - `004-rabbitmq-over-kafka.md`
  - `.github/workflows/ci.yml`: `ruff check`, `mypy`, unit tests, integration + concurrency tests (`testcontainers`), and a short `k6` smoke test.
- **Exit Criteria**: CI workflow passes all checks; `docker compose up` boots a seeded working system cleanly.

---

## 7. Risks, Environment Findings & Mitigations

| Risk / Finding | Impact | Mitigation |
| --- | --- | --- |
| **Host Environment Check**: `docker`, `wsl`, `k6`, and Python 3.11 are **not yet installed** on this Windows host (only Python 3.14.3 was detected). | Docker Compose, `testcontainers`, Postgres 16, Redis 7, RabbitMQ, and `k6` runs cannot execute until installed. | Install **Docker Desktop (with WSL2)** and **k6** before Phase 1 integration/container runs (or run Python 3.11 inside Docker containers for parity while keeping local tooling compatible). |
| **Repo Root Isolation**: `Project 4` currently has no `.git` directory, so `git` walks up to the user home folder. | Accidental pollution or wrong CI context. | Run `git init` inside `Project 4` as the very first step of Phase 1. |
| **Phase 1 Naive Case vs Partial Unique Index**: If `uq_bookings_confirmed_seat` is active from Phase 1, a naive endpoint inserting `CONFIRMED` directly hits `UniqueViolation` (500) rather than storing two `CONFIRMED` rows. | Could confuse what the "before" test demonstrates. | Document and test both failure modes in Phase 1: (a) multiple concurrent clients pass the `SELECT` availability check and enter the critical section (causing duplicate `PENDING_PAYMENT` bookings / double-charge window), and (b) `CONFIRMED` insert hits unhandled `500 IntegrityError` without proper locking. |
| **Deadlocks on Multi-Seat Holds/Bookings**: Locking seats in arbitrary order across concurrent requests causes Postgres deadlocks. | Spurious `40P01` failures under load. | Sort `seat_id` list deterministically before acquiring `FOR UPDATE` locks or Redis holds, and handle retryable serialization/deadlock errors cleanly. |
| **Outbox Polling Latency vs DB Load**: Polling `outbox_events` too aggressively wastes DB CPU; too slowly increases booking latency. | P99 latency spikes or DB saturation. | Use short-interval adaptive polling (e.g., 50ms when active, backoff to 250ms when idle) with `FOR UPDATE SKIP LOCKED` and partial index on `status = 'PENDING'`. |
| **RabbitMQ TTL Retry Ordering**: Per-message or per-queue TTL retry queues can experience head-of-line blocking if backoff varies per message. | Delayed retries behind longer TTLs. | Use tiered fixed-delay retry queues (`5s`, `15s`, `45s`) with uniform TTL per queue before routing to `payment.dlq`. |

---

## 8. Benchmark Status
- All benchmark, latency, throughput, and chaos recovery metrics are **not yet measured**. Every figure will be recorded from real runs on documented hardware in Phases 7–8.
