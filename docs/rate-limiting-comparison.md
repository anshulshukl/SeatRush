# Rate Limiting & Flash-Sale Protection

SeatRush implements two Redis Lua rate-limiting algorithms behind `RATE_LIMIT_ALGORITHM` (`token_bucket` | `sliding_window`), paired with tiered per-endpoint quotas (per-IP and per-user) and global in-flight load shedding.

## Algorithm Comparison

| Dimension | Token Bucket (`app/lua/token_bucket.lua`) | Sliding Window Log (`app/lua/sliding_window.lua`) |
| --- | --- | --- |
| **Redis Data Structure** | Hash (`tokens`, `last_ms`) | Sorted Set (`ZSET` scored by `now_ms`) |
| **Memory per Key** | `O(1)` (2 fields regardless of limit) | `O(limit)` entries inside the window |
| **Burst Handling** | Permits immediate bursts up to `capacity`, then smooths at `refill_rate` | Strict cap of `limit` requests in any rolling `window_ms` interval |
| **Boundary Behavior** | Continuous token refill (no fixed-window boundary spike) | Exact rolling log (no boundary spike) |
| **Clock Source** | Redis server `TIME` inside Lua (immune to API pod clock skew) | Redis server `TIME` inside Lua |
| **Best Fit** | Browsing & interactive UX where short bursts are normal | Strict anti-bot protection on `hold` / `book` endpoints |

## Defense-in-Depth Layers

1. **Global Load Shedding (`LoadShedMiddleware`)**:
   - Tracks in-flight requests and sheds excess load immediately with `503 Service Unavailable` + `Retry-After: 1` before touching Redis or PostgreSQL (exempting `/health` and `/metrics`).
2. **Dual Scope (`IP` + `User ID`)**:
   - Enforces limits against both client IP (`X-Forwarded-For` / socket peer) and `user_id` (`X-User-ID`, query param, or JSON body) so neither distributed botnets targeting one account nor rotating accounts from one IP can bypass limits.
3. **Tiered Endpoint Quotas**:
   - `browse` (`GET /events`, `GET /events/{id}/seats`): higher quota (`120/60s` default)
   - `hold` (`POST /events/.../hold`, `DELETE /holds/...`): tighter quota (`20/60s` default)
   - `book` (`POST /bookings`): tightest quota (`10/60s` default)
4. **Redis Outage Fallback**:
   - If Redis is unreachable, `RateLimitMiddleware` degrades to an in-process sliding-window fallback (`InMemoryFallbackLimiter`) rather than crashing with `500` or failing completely open.
