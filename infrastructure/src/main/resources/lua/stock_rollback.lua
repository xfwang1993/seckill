-- KEYS[1] = seckill:stock:{campaignId:skuId}
-- KEYS[2] = seckill:resv:{campaignId:skuId}
-- ARGV[1] = ticketId
-- Returns: newStock if reservation existed and was rolled back, or -1 if already absent (anti-double-rollback)

local stockKey = KEYS[1]
local resvKey = KEYS[2]
local ticketId = ARGV[1]

if redis.call('HDEL', resvKey, ticketId) == 1 then
    if redis.call('EXISTS', stockKey) == 1 then
        return redis.call('INCR', stockKey)
    end
    return 0
end
return -1
