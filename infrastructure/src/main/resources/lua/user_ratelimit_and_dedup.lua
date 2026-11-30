-- KEYS[1] = seckill:rl:{userId}
-- KEYS[2] = seckill:bk:{userId}:{campaignId}:{skuId}
-- ARGV[1] = explicitNowMs (<= 0 uses authoritative Redis shard TIME to eliminate cross-node skew, T115)
-- ARGV[2] = reqSeq
-- ARGV[3] = candidateTicketId
-- ARGV[4] = holdFlag ("1" = acquire provisional INFLIGHT hold if new, "0" = fast-fail check only, never write bk [F1])
-- ARGV[5] = rateLimitMax (5)
-- ARGV[6] = windowMs (1000)
-- ARGV[7] = inflightHoldTtlSec (30)
-- Returns: {status, existingValueOrEmpty}

local rlKey = KEYS[1]
local bkKey = KEYS[2]
local explicitNow = tonumber(ARGV[1])
local nowMs
if explicitNow and explicitNow > 0 then
    nowMs = explicitNow
else
    local t = redis.call('TIME')
    nowMs = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end
local reqSeq = ARGV[2]
local ticketId = ARGV[3]
local holdFlag = tonumber(ARGV[4])
local limitMax = tonumber(ARGV[5])
local windowMs = tonumber(ARGV[6])
local holdTtl = tonumber(ARGV[7])

-- 1. Precision 1000ms sliding-window rate limit (NFR-13, AC-17, T115)
redis.call('ZREMRANGEBYSCORE', rlKey, '-inf', nowMs - windowMs)
local currentCount = redis.call('ZCARD', rlKey)
if currentCount >= limitMax then
    return {'RATE_LIMITED', ''}
end
redis.call('ZADD', rlKey, nowMs, tostring(nowMs) .. ':' .. reqSeq)
redis.call('PEXPIRE', rlKey, windowMs * 2)

-- 2. Business-key deduplication check (BR-13 priority higher than campaign status)
local existingBk = redis.call('GET', bkKey)
if existingBk then
    return {'DUPLICATE', existingBk}
end

-- 3. Conditional provisional hold (F1, T091): write INFLIGHT:{ticketId} ONLY when pre-check allows stock reserve;
--    promoted to QUEUED:{ticketId} only after stock reserve + ticket write + broker-confirmed enqueue succeed.
if holdFlag == 1 then
    redis.call('SET', bkKey, 'INFLIGHT:' .. ticketId, 'EX', holdTtl)
    return {'ACQUIRED', ''}
end

return {'PASSED_NO_HOLD', ''}
