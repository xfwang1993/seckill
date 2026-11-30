-- KEYS[1] = seckill:bk:{userId}:{campaignId}:{skuId}
-- ARGV[1] = ticketId (or legacy "QUEUED:<ticketId>")
-- Returns: 1 if deleted, 0 if value did not match (CAS guard)

local bkKey = KEYS[1]
local expected = ARGV[1]
local cur = redis.call('GET', bkKey)
if cur and (cur == expected or cur == ('QUEUED:' .. expected) or cur == ('INFLIGHT:' .. expected)) then
    return redis.call('DEL', bkKey)
end
return 0
