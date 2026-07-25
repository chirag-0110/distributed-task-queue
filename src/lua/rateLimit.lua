-- Token Bucket Rate Limiter (atomic via Lua)
-- KEYS[1] = rate limit key
-- ARGV[1] = max tokens (bucket capacity)
-- ARGV[2] = refill rate (tokens per second)
-- ARGV[3] = current timestamp in ms
-- ARGV[4] = tokens to consume (default 1)
--
-- Returns: {allowed (0/1), remaining tokens, retry_after_ms}

local key = KEYS[1]
local maxTokens = tonumber(ARGV[1])
local refillRate = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local consume = tonumber(ARGV[4]) or 1

-- Get current state
local data = redis.call('HMGET', key, 'tokens', 'lastRefill')
local tokens = tonumber(data[1])
local lastRefill = tonumber(data[2])

-- Initialize if first request
if tokens == nil then
  tokens = maxTokens
  lastRefill = now
end

-- Refill tokens based on elapsed time
local elapsed = (now - lastRefill) / 1000  -- convert to seconds
local refilled = elapsed * refillRate
tokens = math.min(maxTokens, tokens + refilled)

-- Try to consume
if tokens >= consume then
  tokens = tokens - consume
  redis.call('HMSET', key, 'tokens', tokens, 'lastRefill', now)
  redis.call('EXPIRE', key, 3600) -- TTL for cleanup
  return {1, math.floor(tokens), 0}
else
  -- Calculate retry after
  local deficit = consume - tokens
  local retryAfter = math.ceil((deficit / refillRate) * 1000)
  redis.call('HMSET', key, 'tokens', tokens, 'lastRefill', now)
  redis.call('EXPIRE', key, 3600)
  return {0, math.floor(tokens), retryAfter}
end
