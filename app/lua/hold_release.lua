-- Atomically release a seat hold only if the caller owns the lock value.
-- KEYS[1]: hold lock key (seat_hold:{event_id}:{seat_id})
-- ARGV[1]: expected owner value ({user_id}:{hold_id})
-- Returns: 1 if deleted, 0 if missing/expired, -1 if owned by another client

local current = redis.call("GET", KEYS[1])
if not current then
    return 0
end
if current ~= ARGV[1] then
    return -1
end
return redis.call("DEL", KEYS[1])
