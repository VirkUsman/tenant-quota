-- KEYS[1] lease zset, ARGV[1] lease id. Returns 1 if a live lease was removed.
local t = redis.call('TIME')
local now_ms = math.floor((t[1] * 1000000 + t[2]) / 1000)
local score = redis.call('ZSCORE', KEYS[1], ARGV[1])
if not score then return 0 end
redis.call('ZREM', KEYS[1], ARGV[1])
if tonumber(score) <= now_ms then return 0 end
return 1
