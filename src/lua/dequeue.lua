-- KEYS[1] = waiting list (sorted set by priority)
-- KEYS[2] = active set
-- KEYS[3] = job hash key prefix
-- ARGS[1] = current timestamp
-- ARGS[2] = lock duration ms
--
-- Atomically moves the highest-priority waiting job to active set.
-- Returns the job ID or nil if queue is empty.

local jobId = redis.call('ZPOPMAX', KEYS[1])
if jobId == nil or #jobId == 0 then
  return nil
end

-- jobId is {member, score}
local id = jobId[1]
local lockUntil = tonumber(ARGV[1]) + tonumber(ARGV[2])

-- Move to active set with lock expiry as score
redis.call('ZADD', KEYS[2], lockUntil, id)

-- Update job status
local jobKey = KEYS[3] .. id
redis.call('HSET', jobKey, 'status', 'active', 'processedAt', ARGV[1])

return id
