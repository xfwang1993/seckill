package com.xfwang1993.seckill.infrastructure.cache;

import com.xfwang1993.seckill.application.port.UserRateLimitPort;
import com.xfwang1993.seckill.domain.shared.BusinessKey;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Redis Cluster {@code {userId}}-colocated Lua executor implementing 1000ms 5/s sliding-window rate limit,
 * conditional {@code holdFlag} business-key reservation (F1), CAS queued-hold release, and {@code PAID} TTL
 * {@code max(7d, campaign.endTime - now + 24h)} (F9, T068).
 */
public final class RedisUserRateLimitAdapter implements UserRateLimitPort {

    private static final int RATE_LIMIT_MAX = 5;
    private static final int RATE_LIMIT_WINDOW_MS = 1000;
    private static final int QUEUED_HOLD_TTL_SEC = 180;
    private static final Duration PENDING_PAYMENT_TTL = Duration.ofMinutes(30);
    private static final Duration MIN_PAID_TTL = Duration.ofDays(7);

    private static final DefaultRedisScript<Long> CHANGE_BUSINESS_KEY = new DefaultRedisScript<>("""
            local old = redis.call('GET', KEYS[1])
            if old then
                local state, ticket = string.match(old, '^([^:]+):([^:]+)')
                if ticket ~= ARGV[1] then return 0 end
                if ARGV[2] == 'QUEUED' and state ~= 'QUEUED' then return 0 end
                if state == 'PAID' and ARGV[2] ~= 'PAID' then return 0 end
            elseif ARGV[2] ~= 'PAID' then
                return 0
            end
            if ARGV[2] == 'DELETE' then return redis.call('DEL', KEYS[1]) end
            redis.call('SET', KEYS[1], ARGV[3], 'PX', ARGV[4])
            return 1
            """, Long.class);

    private final String processId = UUID.randomUUID().toString();
    private final AtomicLong sequence = new AtomicLong();
    private final StringRedisTemplate redisTemplate;
    private final DefaultRedisScript<List> rateLimitAndDedupScript;
    private final DefaultRedisScript<Long> releaseQueuedScript;

    public RedisUserRateLimitAdapter(StringRedisTemplate redisTemplate) {
        this.redisTemplate = Objects.requireNonNull(redisTemplate);
        this.rateLimitAndDedupScript = new DefaultRedisScript<>();
        this.rateLimitAndDedupScript.setLocation(new ClassPathResource("lua/user_ratelimit_and_dedup.lua"));
        this.rateLimitAndDedupScript.setResultType(List.class);

        this.releaseQueuedScript = new DefaultRedisScript<>();
        this.releaseQueuedScript.setLocation(new ClassPathResource("lua/bk_release_queued.lua"));
        this.releaseQueuedScript.setResultType(Long.class);
    }

    @Override
    @SuppressWarnings("unchecked")
    public CheckResult checkRateLimitAndDedup(BusinessKey key, long candidateTicketId, boolean holdFlag, Instant now) {
        List<Object> result = redisTemplate.execute(
                rateLimitAndDedupScript,
                List.of(key.redisRateLimitKey(), key.redisBusinessKey()),
                Long.toString(now.toEpochMilli()),
                processId + ":" + sequence.incrementAndGet(),
                Long.toString(candidateTicketId),
                holdFlag ? "1" : "0",
                Integer.toString(RATE_LIMIT_MAX),
                Integer.toString(RATE_LIMIT_WINDOW_MS),
                Integer.toString(QUEUED_HOLD_TTL_SEC)
        );
        if (result == null || result.isEmpty()) {
            throw new IllegalStateException("Empty Lua result from user_ratelimit_and_dedup.lua");
        }
        String status = String.valueOf(result.get(0));
        String existing = result.size() > 1 && result.get(1) != null ? String.valueOf(result.get(1)) : "";
        return new CheckResult(Outcome.valueOf(status), existing);
    }

    @Override
    public void releaseQueuedHold(BusinessKey key, long ticketId) {
        redisTemplate.execute(releaseQueuedScript, List.of(key.redisBusinessKey()), "QUEUED:" + ticketId);
    }

    @Override
    public void rebindQueuedHold(BusinessKey key, long duplicateTicketId, long originalTicketId) {
        updateBusinessKey(key, duplicateTicketId, "QUEUED", "QUEUED:" + originalTicketId, Duration.ofSeconds(QUEUED_HOLD_TTL_SEC));
    }

    @Override
    public void markPendingPayment(BusinessKey key, long ticketId, long orderId, String paymentId) {
        String val = "PENDING_PAYMENT:" + ticketId + ":" + orderId + ":" + (paymentId == null ? "" : paymentId);
        updateBusinessKey(key, ticketId, "PENDING_PAYMENT", val, PENDING_PAYMENT_TTL);
    }

    @Override
    public void markPaid(BusinessKey key, long ticketId, long orderId, String paymentId, Instant campaignEndTime, Instant now) {
        Duration untilPostEnd = Duration.between(now, campaignEndTime.plus(Duration.ofHours(24)));
        Duration ttl = untilPostEnd.compareTo(MIN_PAID_TTL) > 0 ? untilPostEnd : MIN_PAID_TTL;
        String val = "PAID:" + ticketId + ":" + orderId + ":" + (paymentId == null ? "" : paymentId);
        updateBusinessKey(key, ticketId, "PAID", val, ttl);
    }

    @Override
    public void deleteBusinessKey(BusinessKey key, long ticketId) {
        updateBusinessKey(key, ticketId, "DELETE", "", Duration.ZERO);
    }

    private void updateBusinessKey(BusinessKey key, long ticketId, String action, String value, Duration ttl) {
        redisTemplate.execute(CHANGE_BUSINESS_KEY, List.of(key.redisBusinessKey()),
                Long.toString(ticketId), action, value, Long.toString(ttl.toMillis()));
    }

    @Override
    public Optional<String> findBusinessKeyValue(BusinessKey key) {
        return Optional.ofNullable(redisTemplate.opsForValue().get(key.redisBusinessKey()));
    }
}
