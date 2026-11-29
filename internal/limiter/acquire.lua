-- Atomic acquire: token bucket and concurrency lease together.
-- Either both are taken or neither is.
--
-- KEYS[1] bucket hash {t = micro-tokens, ts = microseconds}
-- KEYS[2] lease zset (member = lease id, score = expiry in ms)
-- ARGV: cost, rate/s, burst, max_concurrent, lease_ttl_ms, lease_id, want_lease(0|1)
--
-- All time comes from Redis TIME, so client clocks never matter.
-- Tokens are held as integer micro-tokens so refill has no float drift.
-- Returns {granted, reason, remaining_tokens, retry_after_ms}
-- reason: 0 none, 1 rate, 2 concurrency, 3 cost above burst

local MICRO = 1000000
-- Upper bound for any expiry or retry this script hands to Redis or the
-- caller: 30 days. A very slow rate with a large burst would otherwise give
-- a refill time PEXPIRE rejects, and the script would fail after HSET.
local MAX_MS = 30 * 24 * 3600 * 1000
local t = redis.call('TIME')
local now_us = t[1] * MICRO + t[2]
local now_ms = math.floor(now_us / 1000)

local cost = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local burst = tonumber(ARGV[3])
local max_conc = tonumber(ARGV[4])
local ttl_ms = tonumber(ARGV[5])
local lease_id = ARGV[6]
local want_lease = ARGV[7] == '1' and max_conc > 0

local use_bucket = rate > 0
local cap = burst * MICRO
local tokens = cap
local ts = now_us
local rebased = false

if use_bucket then
  if cost > burst then
    return {0, 3, 0, 0}
  end
  local h = redis.call('HMGET', KEYS[1], 't', 'ts')
  local stored = tonumber(h[1])
  if stored ~= nil then
    -- Cap even when nothing is added: a reload may have lowered burst.
    tokens = math.min(cap, stored)
    ts = tonumber(h[2])
    local elapsed = now_us - ts
    if elapsed < 0 then
      -- Redis's clock went backwards (failover, NTP step). Restart the
      -- refill from now rather than wait for the clock to pass ts again.
      ts = now_us
      rebased = true
    else
      local add = math.floor(elapsed * rate)
      if add > 0 then
        tokens = math.min(cap, tokens + add)
        ts = now_us
      end
    end
  end
end

local reason = 0
local retry_ms = 0

if use_bucket and cost > 0 and tokens < cost * MICRO then
  reason = 1
  retry_ms = math.min(MAX_MS, math.ceil(((cost * MICRO - tokens) / rate) / 1000))
end

if want_lease then
  redis.call('ZREMRANGEBYSCORE', KEYS[2], '-inf', now_ms)
  if reason == 0 and redis.call('ZCARD', KEYS[2]) >= max_conc then
    reason = 2
    local first = redis.call('ZRANGE', KEYS[2], 0, 0, 'WITHSCORES')
    retry_ms = math.max(1, tonumber(first[2]) - now_ms)
  end
end

if reason ~= 0 then
  if rebased then
    redis.call('HSET', KEYS[1], 't', string.format('%.0f', tokens), 'ts', string.format('%.0f', ts))
  end
  return {0, reason, math.floor(tokens / MICRO), retry_ms}
end

if use_bucket then
  tokens = tokens - cost * MICRO
  redis.call('HSET', KEYS[1], 't', string.format('%.0f', tokens), 'ts', string.format('%.0f', ts))
  -- Keep the key until the bucket would be full again, plus a second of slack.
  local refill_ms = math.min(MAX_MS, math.ceil(cap / rate / 1000) + 1000)
  redis.call('PEXPIRE', KEYS[1], refill_ms)
end

if want_lease then
  redis.call('ZADD', KEYS[2], now_ms + ttl_ms, lease_id)
  if redis.call('PTTL', KEYS[2]) < ttl_ms then
    redis.call('PEXPIRE', KEYS[2], ttl_ms)
  end
end

return {1, 0, math.floor(tokens / MICRO), 0}
