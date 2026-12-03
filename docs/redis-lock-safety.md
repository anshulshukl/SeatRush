# Redis Lock Safety in SeatRush

## Why a Naive Redis Lock Is Unsafe

A naive distributed lock in Redis (`SET key value NX EX 300` followed later by `DEL key`, or even multi-node Redlock without fencing) has four classic failure modes:

1. **Process Pauses / Network Delays Exceeding TTL (The Slow-Client Race)**
   - Client A acquires lock `seat_hold:E1:S1` with TTL = 300s.
   - Client A experiences a GC pause, CPU starvation, or network stall for 305s.
   - At `t = 300s`, Redis expires the key. Client B acquires the lock and starts checkout.
   - At `t = 305s`, Client A wakes up unaware its lock expired and sends `POST /bookings`, overwriting Client B's state if the storage layer does not validate a fencing token.

2. **Non-Atomic / Unchecked Release (`DEL` Without Owner Check)**
   - If Client A simply runs `DEL seat_hold:E1:S1` upon finishing or erroring after its own TTL expired, Client A accidentally deletes **Client B's** active lock, opening the door for Client C to acquire a second concurrent lock.

3. **Non-Atomic `SET NX` + `EXPIRE`**
   - Calling `SETNX` and `EXPIRE` as two separate commands can leave a lock without a TTL if the client crashes between the two calls, permanently wedging the seat.

4. **Redis Failover / Volatile State Loss & Clock Drift**
   - Redis replication is asynchronous by default. If a primary crashes before replicating a `SET NX` write and a replica is promoted, two clients can both believe they hold the lock. Similarly, wall-clock jumps (`NTP` adjustments) or persistence gaps on restart can drop active locks.

---

## What SeatRush's Design Guarantees

SeatRush uses Redis strictly as a **fast-path contention filter**, backed by **fencing tokens** and **PostgreSQL as the single source of truth**:

1. **Atomic Acquire (`app/lua/hold_acquire.lua`)**
   - Executes `SET seat_hold:{event}:{seat} {user_id}:{hold_id} NX PX {ttl_ms}` and `INCR seat_fence:{event}:{seat}` inside a single atomic Redis Lua script.

2. **Atomic Owner-Checked Release (`app/lua/hold_release.lua`)**
   - Compares `GET seat_hold:{event}:{seat}` against the caller's `{user_id}:{hold_id}` before calling `DEL`, returning `-1` if another owner currently holds the key.

3. **Monotonic Fencing Tokens Validated in PostgreSQL**
   - Every hold stores `fencing_token = max(redis_token, seat.last_fencing_token + 1)` on both `holds` and `seats.last_fencing_token`.
   - `POST /bookings` locks `seats` and `holds` with `FOR UPDATE` and rejects any request where `fencing_token != hold.fencing_token` or `fencing_token < seat.last_fencing_token` or `hold.expires_at <= now()`.
   - A slow client whose hold expired can **never** confirm a booking even if it believed it held the lock.

4. **Independent DB Reconciliation Sweeper (`app/workers/hold_sweeper.py`)**
   - Periodically expires `holds WHERE status = 'ACTIVE' AND expires_at <= now()` using `FOR UPDATE SKIP LOCKED`, ensuring Postgres state converges even if Redis evicts keys or misses releases.

5. **Fail-Closed Degradation on Redis Outage**
   - If Redis times out or disconnects, `HoldService` catches `RedisError`/`OSError` and falls back to PostgreSQL `SELECT ... FOR UPDATE` + partial unique index `uq_holds_active_seat`. Correctness never fails open.

---

## What SeatRush's Redis Lock Does *Not* Guarantee

- **Redis itself is not linearizable across crashes/failover**: If Redis loses keys on a crash/restart, Redis `INCR` may reset and Redis may briefly allow a second `SET NX` request through to Postgres.
- **Brief Redis-only block on mid-request API crash**: If an API worker crashes *after* `hold_acquire.lua` sets the Redis key and *before* Postgres commits, that seat remains un-holdable via Redis until the TTL expires (bounded by `hold_ttl_seconds`), though Postgres remains consistent.
- **True mutual exclusion comes from PostgreSQL**: Redis absorbs hot-seat burst traffic and reduces Postgres lock contention, while PostgreSQL ACID transactions, `FOR UPDATE`, fencing tokens, and partial unique indexes enforce all non-negotiable invariants.
