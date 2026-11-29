package com.xfwang1993.seckill.infrastructure.cache;

import com.xfwang1993.seckill.application.port.TicketCachePort;
import com.xfwang1993.seckill.domain.order.OrderStatus;
import com.xfwang1993.seckill.domain.purchase.PurchaseTicketView;
import com.xfwang1993.seckill.domain.purchase.TicketStatus;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.BusinessKey;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Redis HASH cache storing ONLY winning tickets ({@code seckill:ticket:{ticketId}}, T032).
 * Never cached in Caffeine L1; expired keys permanently fall back to {@code seckill_order(ticket_id UNIQUE)}.
 */
public final class RedisTicketCacheAdapter implements TicketCachePort {

    private static final DefaultRedisScript<Long> WRITE_TICKET = new DefaultRedisScript<>("""
            local status = redis.call('HGET', KEYS[1], 'status')
            if (ARGV[2] == 'QUEUED' and status) or (ARGV[2] == 'FAILED' and status == 'SUCCEEDED') then return 0 end
            local old = redis.call('HGET', KEYS[1], 'orderStatus')
            if ARGV[3] == 'PENDING_PAYMENT' and (old == 'PAID' or old == 'CANCELED') then return 0 end
            if ARGV[3] == 'PENDING_PAYMENT' and ARGV[4] == '' and
                    (redis.call('HGET', KEYS[1], 'paymentId') or '') ~= '' then return 0 end
            redis.call('HSET', KEYS[1], unpack(ARGV, 5))
            redis.call('PEXPIRE', KEYS[1], ARGV[1])
            return 1
            """, Long.class);

    private final StringRedisTemplate redisTemplate;

    public RedisTicketCacheAdapter(StringRedisTemplate redisTemplate) {
        this.redisTemplate = Objects.requireNonNull(redisTemplate);
    }

    @Override
    public void putQueued(PurchaseTicketView ticket, Duration ttl) {
        writeHash(ticket, ttl);
    }

    @Override
    public void putTerminal(PurchaseTicketView ticket, Duration ttl) {
        writeHash(ticket, ttl);
    }

    @Override
    public Optional<PurchaseTicketView> find(long ticketId) {
        Map<Object, Object> map = redisTemplate.opsForHash().entries(BusinessKey.winningTicketRedisKey(ticketId));
        if (map == null || map.isEmpty()) {
            return Optional.empty();
        }
        String userId = str(map.get("userId"));
        long campaignId = Long.parseLong(str(map.get("campaignId")));
        String skuId = str(map.get("skuId"));
        TicketStatus status = TicketStatus.valueOf(str(map.get("status")));
        Long orderId = map.containsKey("orderId") && !str(map.get("orderId")).isBlank()
                ? Long.parseLong(str(map.get("orderId"))) : null;
        String paymentId = emptyToNull(str(map.get("paymentId")));
        OrderStatus orderStatus = map.containsKey("orderStatus") && !str(map.get("orderStatus")).isBlank()
                ? OrderStatus.valueOf(str(map.get("orderStatus"))) : null;
        BusinessErrorCode failCode = map.containsKey("failCode") && !str(map.get("failCode")).isBlank()
                ? BusinessErrorCode.valueOf(str(map.get("failCode"))) : null;
        String failMessage = emptyToNull(str(map.get("failMessage")));
        Instant createdAt = Instant.ofEpochMilli(Long.parseLong(str(map.get("createdAt"))));
        Instant finalizedAt = map.containsKey("finalizedAt") && !str(map.get("finalizedAt")).isBlank()
                ? Instant.ofEpochMilli(Long.parseLong(str(map.get("finalizedAt")))) : null;
        return Optional.of(new PurchaseTicketView(
                Long.toString(ticketId), userId, campaignId, skuId, status,
                orderId, paymentId, orderStatus, failCode, failMessage, createdAt, finalizedAt
        ));
    }

    @Override
    public void delete(long ticketId) {
        redisTemplate.delete(BusinessKey.winningTicketRedisKey(ticketId));
    }

    private void writeHash(PurchaseTicketView t, Duration ttl) {
        String key = BusinessKey.winningTicketRedisKey(Long.parseLong(t.ticketId()));
        Map<String, String> fields = new LinkedHashMap<>();
        fields.put("userId", t.userId());
        fields.put("campaignId", Long.toString(t.campaignId()));
        fields.put("skuId", t.skuId());
        fields.put("status", t.status().name());
        fields.put("orderId", t.orderId() == null ? "" : Long.toString(t.orderId()));
        fields.put("paymentId", t.paymentId() == null ? "" : t.paymentId());
        fields.put("orderStatus", t.orderStatus() == null ? "" : t.orderStatus().name());
        fields.put("failCode", t.failCode() == null ? "" : t.failCode().name());
        fields.put("failMessage", t.failMessage() == null ? "" : t.failMessage());
        fields.put("createdAt", Long.toString(t.createdAt().toEpochMilli()));
        fields.put("finalizedAt", t.finalizedAt() == null ? "" : Long.toString(t.finalizedAt().toEpochMilli()));
        List<String> args = new ArrayList<>(List.of(Long.toString(ttl.toMillis()), fields.get("status"),
                fields.get("orderStatus"), fields.get("paymentId")));
        fields.forEach((field, value) -> {
            args.add(field);
            args.add(value);
        });
        redisTemplate.execute(WRITE_TICKET, List.of(key), args.toArray());
    }

    private static String str(Object o) {
        return o == null ? "" : String.valueOf(o);
    }

    private static String emptyToNull(String s) {
        return (s == null || s.isBlank()) ? null : s;
    }
}
