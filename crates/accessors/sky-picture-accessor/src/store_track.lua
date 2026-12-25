-- Stores one Track in its hash, unless the hash already holds a newer one.
-- Runs inside Redis as one step, so no other write can come between the check and the set.
--
-- KEYS[1]   track:<sensor_id>:<target_id>
-- ARGV[1]   timestamp_us of this Track
-- ARGV[2]   time to live in seconds
-- ARGV[3..] field, value, field, value, ...
--
-- Returns 1 if the Track was written, 0 if it was older than the stored one.

local stored = redis.call('HGET', KEYS[1], 'timestamp_us')
if stored and tonumber(stored) > tonumber(ARGV[1]) then
  return 0
end

redis.call('HSET', KEYS[1], unpack(ARGV, 3))
redis.call('EXPIRE', KEYS[1], ARGV[2])
return 1
