-- KEYS[1] = seckill:stock:{campaignId:skuId}
-- KEYS[2] = seckill:restored:{campaignId:skuId}
-- ARGV[1] = orderId
-- ARGV[2] = totalStock
-- ARGV[3] = restoredSetTtlSec (604800 = 7d)
-- Returns: {1, newStock} if newly restored, or {0, currentStock} if already restored

local stockKey = KEYS[1]
local restoredKey = KEYS[2]
local orderId = ARGV[1]
local totalStock = tonumber(ARGV[2])
local setTtl = tonumber(ARGV[3])

local added = redis.call('SADD', restoredKey, orderId)
if added == 0 then
    local cur = redis.call('GET', stockKey)
    return {0, cur and tonumber(cur) or -1}
end
redis.call('EXPIRE', restoredKey, setTtl)

local raw = redis.call('GET', stockKey)
if not raw then
    return {1, -1}
end
local current = tonumber(raw)
if current < totalStock then
    local nextVal = redis.call('INCR', stockKey)
    return {1, nextVal}
end
return {1, current}
