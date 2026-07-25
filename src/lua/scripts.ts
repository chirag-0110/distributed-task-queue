// Lua scripts inlined as constants to avoid filesystem reads and import.meta.url issues

export const DEQUEUE_SCRIPT = `
local jobId = redis.call('ZPOPMAX', KEYS[1])
if jobId == nil or #jobId == 0 then
  return nil
end
local id = jobId[1]
local lockUntil = tonumber(ARGV[1]) + tonumber(ARGV[2])
redis.call('ZADD', KEYS[2], lockUntil, id)
local jobKey = KEYS[3] .. id
redis.call('HSET', jobKey, 'status', 'active', 'processedAt', ARGV[1])
return id
`;

export const RATE_LIMIT_SCRIPT = `
local key = KEYS[1]
local maxTokens = tonumber(ARGV[1])
local refillRate = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local consume = tonumber(ARGV[4]) or 1
local data = redis.call('HMGET', key, 'tokens', 'lastRefill')
local tokens = tonumber(data[1])
local lastRefill = tonumber(data[2])
if tokens == nil then
  tokens = maxTokens
  lastRefill = now
end
local elapsed = (now - lastRefill) / 1000
local refilled = elapsed * refillRate
tokens = math.min(maxTokens, tokens + refilled)
if tokens >= consume then
  tokens = tokens - consume
  redis.call('HMSET', key, 'tokens', tokens, 'lastRefill', now)
  redis.call('EXPIRE', key, 3600)
  return {1, math.floor(tokens), 0}
else
  local deficit = consume - tokens
  local retryAfter = math.ceil((deficit / refillRate) * 1000)
  redis.call('HMSET', key, 'tokens', tokens, 'lastRefill', now)
  redis.call('EXPIRE', key, 3600)
  return {0, math.floor(tokens), retryAfter}
end
`;

export const PROMOTE_DELAYED_SCRIPT = `
local delayed = KEYS[1]
local waiting = KEYS[2]
local prefix = KEYS[3]
local now = tonumber(ARGV[1])
local limit = tonumber(ARGV[2]) or 100
local jobs = redis.call('ZRANGEBYSCORE', delayed, '-inf', now, 'LIMIT', 0, limit)
local promoted = 0
for _, jobId in ipairs(jobs) do
  redis.call('ZREM', delayed, jobId)
  local priority = tonumber(redis.call('HGET', prefix .. jobId, 'priority')) or 5
  redis.call('ZADD', waiting, priority, jobId)
  redis.call('HSET', prefix .. jobId, 'status', 'waiting', 'nextRetryAt', '')
  promoted = promoted + 1
end
return promoted
`;

export const RECLAIM_STALLED_SCRIPT = `
local active = KEYS[1]
local waiting = KEYS[2]
local prefix = KEYS[3]
local now = tonumber(ARGV[1])
local limit = tonumber(ARGV[2]) or 50
local stalled = redis.call('ZRANGEBYSCORE', active, '-inf', now, 'LIMIT', 0, limit)
local reclaimed = 0
for _, jobId in ipairs(stalled) do
  local jobKey = prefix .. jobId
  local attempts = tonumber(redis.call('HGET', jobKey, 'attempts')) or 0
  local maxRetries = tonumber(redis.call('HGET', jobKey, 'maxRetries')) or 3
  redis.call('ZREM', active, jobId)
  if attempts >= maxRetries then
    redis.call('HSET', jobKey, 'status', 'failed', 'error', 'Job stalled and exceeded max retries', 'failedAt', now)
  else
    local priority = tonumber(redis.call('HGET', jobKey, 'priority')) or 5
    redis.call('ZADD', waiting, priority, jobId)
    redis.call('HSET', jobKey, 'status', 'waiting')
  end
  reclaimed = reclaimed + 1
end
return reclaimed
`;
