-- Promote delayed jobs that are now eligible
-- KEYS[1] = delayed sorted set (score = execute-at timestamp)
-- KEYS[2] = waiting sorted set
-- KEYS[3] = job hash key prefix
-- ARGV[1] = current timestamp
-- ARGV[2] = max jobs to promote per call
--
-- Returns: number of jobs promoted

local delayed = KEYS[1]
local waiting = KEYS[2]
local prefix = KEYS[3]
local now = tonumber(ARGV[1])
local limit = tonumber(ARGV[2]) or 100

-- Get jobs whose scheduled time has passed
local jobs = redis.call('ZRANGEBYSCORE', delayed, '-inf', now, 'LIMIT', 0, limit)
local promoted = 0

for _, jobId in ipairs(jobs) do
  -- Remove from delayed
  redis.call('ZREM', delayed, jobId)

  -- Get job priority
  local priority = tonumber(redis.call('HGET', prefix .. jobId, 'priority')) or 5

  -- Add to waiting with priority as score
  redis.call('ZADD', waiting, priority, jobId)

  -- Update status
  redis.call('HSET', prefix .. jobId, 'status', 'waiting', 'nextRetryAt', '')

  promoted = promoted + 1
end

return promoted
