-- KEYS[1] = seckill:bk:{userId}:{campaignId}:{skuId}
-- ARGV[1] = expectedValue ("QUEUED:<ticketId>")
-- Returns: 1 if deleted, 0 if value did not match (CAS guard)

local bkKey = KEYS[1]
local expected = ARGV[1]
if redis.call('GET', bkKey) == expected then
    return redis.call('DEL', bkKey)
end
return 0
