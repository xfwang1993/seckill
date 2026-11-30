-- KEYS[1] = seckill:stock:{campaignId:skuId}
-- KEYS[2] = seckill:resv:{campaignId:skuId}
-- ARGV[1] = ticketId
-- ARGV[2] = userId
-- ARGV[3] = nowMs
-- Returns: {1, remainingAfter} on success, or {0, currentStockOrNeg1} on OUT_OF_STOCK

local stockKey = KEYS[1]
local resvKey = KEYS[2]
local ticketId = ARGV[1]
local userId = ARGV[2]
local nowMs = ARGV[3]

local stockRaw = redis.call('GET', stockKey)
if not stockRaw then
    return {0, -1}
end
local stock = tonumber(stockRaw)
if not stock or stock < 1 then
    return {0, 0}
end

local remaining = redis.call('DECR', stockKey)
redis.call('HSET', resvKey, ticketId, userId .. ':' .. nowMs)
local stockTtl = redis.call('TTL', stockKey)
if stockTtl and stockTtl > 0 then
    redis.call('EXPIRE', resvKey, stockTtl)
else
    redis.call('EXPIRE', resvKey, 86400)
end
return {1, remaining}
