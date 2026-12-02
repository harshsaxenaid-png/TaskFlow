local bucket_key = KEYS[1]
local metrics_key = KEYS[2]

local capacity = tonumber(ARGV[1])
local refill_per_sec = tonumber(ARGV[2])

local SCALE = 1000000

if not capacity or capacity < 1 or capacity > 1000000 or capacity ~= math.floor(capacity) then
    return redis.error_reply("ERR invalid capacity")
end
if not refill_per_sec or refill_per_sec < 1 or refill_per_sec > 100000 or refill_per_sec ~= math.floor(refill_per_sec) then
    return redis.error_reply("ERR invalid refill_per_second")
end

local b_type = redis.call("TYPE", bucket_key)["ok"]
if b_type ~= "none" and b_type ~= "hash" then
    return redis.error_reply("ERR invalid bucket_key type")
end
local m_type = redis.call("TYPE", metrics_key)["ok"]
if m_type ~= "none" and m_type ~= "hash" then
    return redis.error_reply("ERR invalid metrics_key type")
end

local t = redis.call("TIME")
local now_us = tonumber(t[1]) * 1000000 + tonumber(t[2])
local cap_units = capacity * SCALE

local raw_tokens = redis.call("HGET", bucket_key, "tokens")
local raw_last = redis.call("HGET", bucket_key, "last_refill_us")

local tokens
local last_us

if raw_tokens == false or raw_last == false then
    tokens = cap_units
    last_us = now_us
else
    tokens = tonumber(raw_tokens) or cap_units
    last_us = tonumber(raw_last) or now_us
    if tokens < 0 then
        tokens = 0
    elseif tokens > cap_units then
        tokens = cap_units
    end

    if now_us > last_us then
        local elapsed_us = now_us - last_us
        -- Cap elapsed time before multiplication to keep exact Lua 53-bit integer math safe.
        local max_needed_us = math.floor((cap_units + refill_per_sec - 1) / refill_per_sec)
        if elapsed_us >= max_needed_us then
            tokens = cap_units
        else
            local added = elapsed_us * refill_per_sec
            tokens = math.min(cap_units, tokens + added)
        end
        last_us = now_us
    end
    -- Backward clock movement (now_us <= last_us): elapsed_us = 0, keep stored last_us.
end

local allowed = 0
local retry_after = 0

if tokens >= SCALE then
    allowed = 1
    tokens = tokens - SCALE
else
    allowed = 0
    local missing_units = SCALE - tokens
    local denom = refill_per_sec * SCALE
    retry_after = math.floor((missing_units + denom - 1) / denom)
    if retry_after < 1 then
        retry_after = 1
    end
end

redis.call("HSET", bucket_key, "tokens", string.format("%.0f", tokens), "last_refill_us", string.format("%.0f", last_us))

local full_refill_secs = math.floor((capacity + refill_per_sec - 1) / refill_per_sec)
local ttl_secs = math.max(2, full_refill_secs * 2 + 10)
redis.call("EXPIRE", bucket_key, ttl_secs)

local remaining = math.floor(tokens / SCALE)

if allowed == 1 then
    redis.call("HINCRBY", metrics_key, "allowed_total", 1)
    redis.call("HINCRBY", metrics_key, "token_bucket_allowed", 1)
else
    redis.call("HINCRBY", metrics_key, "rejected_total", 1)
    redis.call("HINCRBY", metrics_key, "token_bucket_rejected", 1)
end

return {allowed, remaining, retry_after}
