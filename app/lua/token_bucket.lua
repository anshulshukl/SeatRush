-- Atomic Redis Token Bucket rate limiter using server TIME.
-- KEYS[1]: bucket key
-- ARGV[1]: capacity (max burst tokens)
-- ARGV[2]: refill_rate_per_ms (tokens added per millisecond)
-- ARGV[3]: requested tokens (usually 1)
-- Returns: {allowed (1|0), remaining_tokens, retry_after_ms, capacity}

local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local requested = tonumber(ARGV[3])

local time_parts = redis.call("TIME")
local now_ms = tonumber(time_parts[1]) * 1000 + math.floor(tonumber(time_parts[2]) / 1000)

local state = redis.call("HMGET", KEYS[1], "tokens", "last_ms")
local tokens = tonumber(state[1])
local last_ms = tonumber(state[2])

if tokens == nil or last_ms == nil then
    tokens = capacity
    last_ms = now_ms
else
    local elapsed = math.max(0, now_ms - last_ms)
    tokens = math.min(capacity, tokens + (elapsed * refill_rate))
    last_ms = now_ms
end

local allowed = 0
local retry_after_ms = 0

if tokens >= requested then
    tokens = tokens - requested
    allowed = 1
else
    local deficit = requested - tokens
    retry_after_ms = math.max(1, math.ceil(deficit / refill_rate))
end

local ttl_ms = math.max(1000, math.ceil(capacity / refill_rate) * 2)
redis.call("HSET", KEYS[1], "tokens", tostring(tokens), "last_ms", tostring(last_ms))
redis.call("PEXPIRE", KEYS[1], ttl_ms)

return {allowed, math.floor(tokens), retry_after_ms, capacity}
