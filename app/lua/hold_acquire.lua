-- Atomically acquire a seat hold with TTL and generate a monotonic fencing token.
-- KEYS[1]: hold lock key (seat_hold:{event_id}:{seat_id})
-- KEYS[2]: fencing counter key (seat_fence:{event_id}:{seat_id})
-- ARGV[1]: owner value ({user_id}:{hold_id})
-- ARGV[2]: ttl in milliseconds
-- Returns: {acquired (1|0), fencing_token, ttl_ms}

local ttl_ms = tonumber(ARGV[2])
local acquired = redis.call("SET", KEYS[1], ARGV[1], "NX", "PX", ttl_ms)
if not acquired then
    local pttl = redis.call("PTTL", KEYS[1])
    return {0, 0, pttl}
end

local token = redis.call("INCR", KEYS[2])
return {1, token, ttl_ms}
