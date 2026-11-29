-- KEYS[1] = seckill:stock:{campaignId:skuId}
-- ARGV[1] = targetStock
-- ARGV[2] = ttlSec
-- ARGV[3] = mode ("WARMUP_NX" | "RECONCILE")
-- RECONCILE also receives KEYS[2] = reservations, ARGV[4..5] = observed stock & reservation count.
-- Returns: {changed(1/0), resultingStock}

local stockKey = KEYS[1]
local target = tonumber(ARGV[1])
local ttlSec = tonumber(ARGV[2])
local mode = ARGV[3]

if mode == 'WARMUP_NX' then
    local ok = redis.call('SET', stockKey, target, 'EX', ttlSec, 'NX')
    if ok then
        return {1, target}
    end
    return {0, tonumber(redis.call('GET', stockKey) or '0')}
end

if mode == 'RECONCILE' then
    local current = tonumber(redis.call('GET', stockKey))
    local inFlight = redis.call('HLEN', KEYS[2])
    local nextStock = math.max(0, target - inFlight)
    if current ~= tonumber(ARGV[4]) or inFlight ~= tonumber(ARGV[5])
            or nextStock == current or (nextStock > current and inFlight ~= 0) then
        return {0, current or -1}
    end
    redis.call('SET', stockKey, nextStock, 'KEEPTTL')
    return {1, nextStock}
end
return {0, -1}
