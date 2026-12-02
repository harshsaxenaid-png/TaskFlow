local zset_key = KEYS[1]
local seq_key = KEYS[2]
local metrics_key = KEYS[3]

local limit = tonumber(ARGV[1])
local window_seconds = tonumber(ARGV[2])

if not limit or limit < 1 or limit > 100000 or limit ~= math.floor(limit) then
    return redis.error_reply("ERR invalid window_limit")
end
if not window_seconds or window_seconds < 1 or window_seconds > 86400 or window_seconds ~= math.floor(window_seconds) then
    return redis.error_reply("ERR invalid window_seconds")
end

local z_type = redis.call("TYPE", zset_key)["ok"]
if z_type ~= "none" and z_type ~= "zset" then
    return redis.error_reply("ERR invalid zset_key type")
end
local s_type = redis.call("TYPE", seq_key)["ok"]
if s_type ~= "none" and s_type ~= "string" then
    return redis.error_reply("ERR invalid seq_key type")
end
local m_type = redis.call("TYPE", metrics_key)["ok"]
if m_type ~= "none" and m_type ~= "hash" then
    return redis.error_reply("ERR invalid metrics_key type")
end

local t = redis.call("TIME")
local now_us = tonumber(t[1]) * 1000000 + tonumber(t[2])
local window_us = window_seconds * 1000000
local cutoff_us = now_us - window_us

-- Active window is (now - W, now]; entries <= cutoff_us are expired.
redis.call("ZREMRANGEBYSCORE", zset_key, "-inf", cutoff_us)

local current_count = redis.call("ZCARD", zset_key)
local allowed = 0
local remaining = 0
local retry_after = 0

if current_count < limit then
    local seq = redis.call("INCR", seq_key)
    local member = string.format("%.0f:%d", now_us, seq)
    redis.call("ZADD", zset_key, now_us, member)
    allowed = 1
    remaining = limit - (current_count + 1)
else
    allowed = 0
    remaining = 0
    local oldest = redis.call("ZRANGE", zset_key, 0, 0, "WITHSCORES")
    local oldest_us = oldest[2] and tonumber(oldest[2]) or now_us
    local wait_us = (oldest_us + window_us) - now_us
    if wait_us <= 0 then
        retry_after = 1
    else
        retry_after = math.floor((wait_us + 999999) / 1000000)
    end
end

local newest = redis.call("ZRANGE", zset_key, -1, -1, "WITHSCORES")
local newest_us = newest[2] and tonumber(newest[2]) or now_us
local extra_secs = 0
if newest_us > now_us then
    extra_secs = math.floor(((newest_us - now_us) + 999999) / 1000000)
end
local ttl_secs = math.max(2, window_seconds + extra_secs + 10)
redis.call("EXPIRE", zset_key, ttl_secs)
redis.call("EXPIRE", seq_key, ttl_secs)

if allowed == 1 then
    redis.call("HINCRBY", metrics_key, "allowed_total", 1)
    redis.call("HINCRBY", metrics_key, "sliding_window_allowed", 1)
else
    redis.call("HINCRBY", metrics_key, "rejected_total", 1)
    redis.call("HINCRBY", metrics_key, "sliding_window_rejected", 1)
end

return {allowed, remaining, retry_after}
