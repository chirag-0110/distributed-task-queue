-- Reclaim stalled jobs (lock expired in active set)
-- KEYS[1] = active sorted set (score = lock expiry timestamp)
-- KEYS[2] = waiting sorted set
-- KEYS[3] = job hash key prefix
-- ARGV[1] = current timestamp
-- ARGV[2] = max jobs to reclaim
--
-- Returns: number of jobs reclaimed

local active = KEYS[1]
local waiting = KEYS[2]
local prefix = KEYS[3]
local now = tonumber(ARGV[1])
local limit = tonumber(ARGV[2]) or 50

-- Find jobs whose lock has expired
local stalled = redis.call('ZRANGEBYSCORE', active, '-inf', now, 'LIMIT', 0, limit)
local reclaimed = 0

for _, jobId in ipairs(stalled) do
  local jobKey = prefix .. jobId
  local attempts = tonumber(redis.call('HGET', jobKey, 'attempts')) or 0
  local maxRetries = tonumber(redis.call('HGET', jobKey, 'maxRetries')) or 3

  -- Remove from active
  redis.call('ZREM', active, jobId)

  if attempts >= maxRetries then
    -- Move to failed / will be picked up by DLQ
    redis.call('HSET', jobKey, 'status', 'failed', 'error', 'Job stalled and exceeded max retries', 'failedAt', now)
  else
    -- Re-queue with same priority
    local priority = tonumber(redis.call('HGET', jobKey, 'priority')) or 5
    redis.call('ZADD', waiting, priority, jobId)
    redis.call('HSET', jobKey, 'status', 'waiting')
  end

  reclaimed = reclaimed + 1
end

return reclaimed
