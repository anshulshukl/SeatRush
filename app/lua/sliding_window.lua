-- Atomic Redis Sliding Window Log rate limiter using server TIME and ZSET.
-- KEYS[1]: window key
-- ARGV[1]: limit (max requests in window)
-- ARGV[2]: window_ms
-- ARGV[3]: unique member id for this request
-- Returns: {allowed (1|0), remaining, retry_after_ms, limit}

local limit = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])
local member = ARGV[3]

local time_parts = redis.call("TIME")
local now_ms = tonumber(time_parts[1]) * 1000 + math.floor(tonumber(time_parts[2]) / 1000)
local window_start = now_ms - window_ms

redis.call("ZREMRANGEBYSCORE", KEYS[1], "-inf", window_start)
local current_count = redis.call("ZCARD", KEYS[1])

if current_count < limit then
    redis.call("ZADD", KEYS[1], now_ms, member)
    redis.call("PEXPIRE", KEYS[1], window_ms)
    return {1, limit - current_count - 1, 0, limit}
end

local oldest = redis.call("ZRANGE", KEYS[1], 0, 0, "WITHSCORES")
local retry_after_ms = window_ms
if #oldest >= 2 then
    retry_after_ms = math.max(1, (tonumber(oldest[2]) + window_ms) - now_ms)
end

redis.call("PEXPIRE", KEYS[1], window_ms)
return {0, 0, retry_after_ms, limit}
