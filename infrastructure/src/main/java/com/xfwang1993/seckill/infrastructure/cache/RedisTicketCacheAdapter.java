package com.xfwang1993.seckill.infrastructure.cache;

import com.xfwang1993.seckill.application.port.TicketCachePort;
import com.xfwang1993.seckill.domain.order.OrderStatus;
import com.xfwang1993.seckill.domain.purchase.PurchaseTicketView;
import com.xfwang1993.seckill.domain.purchase.TicketStatus;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.BusinessKey;
import com.xfwang1993.seckill.domain.shared.DomainException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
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
import java.util.function.Supplier;

/**
 * Redis HASH cache storing ONLY winning tickets ({@code seckill:ticket:{ticketId}}, T032, T126).
 * Never cached in Caffeine L1; expired keys permanently fall back to {@code seckill_order(ticket_id UNIQUE)}.
 */
public final class RedisTicketCacheAdapter implements TicketCachePort {

    private static final DefaultRedisScript<Long> WRITE_TICKET = new DefaultRedisScript<>("""
            local status = redis.call('HGET', KEYS[1], 'status')
            if ARGV[2] == 'QUEUED' and status then return 0 end
            if status == 'SUCCEEDED' and ARGV[2] ~= 'SUCCEEDED' then return 0 end
            if status == 'FAILED' and ARGV[2] ~= 'FAILED' then return 0 end
            local old = redis.call('HGET', KEYS[1], 'orderStatus')
            if (old == 'PAID' or old == 'CANCELED') and ARGV[3] ~= old then return 0 end
            if ARGV[3] == 'PENDING_PAYMENT' and ARGV[4] == '' and
                    (redis.call('HGET', KEYS[1], 'paymentId') or '') ~= '' then return 0 end
            redis.call('HSET', KEYS[1], unpack(ARGV, 5))
            redis.call('PEXPIRE', KEYS[1], ARGV[1])
            return 1
            """, Long.class);

    private final StringRedisTemplate redisTemplate;
    private final CircuitBreaker circuitBreaker;

    public RedisTicketCacheAdapter(StringRedisTemplate redisTemplate) {
        this(redisTemplate, null);
    }

    public RedisTicketCacheAdapter(StringRedisTemplate redisTemplate, CircuitBreaker circuitBreaker) {
        this.redisTemplate = Objects.requireNonNull(redisTemplate);
        this.circuitBreaker = circuitBreaker;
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
        return guarded(() -> {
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
        });
    }

    @Override
    public void delete(long ticketId) {
        guarded(() -> {
            redisTemplate.delete(BusinessKey.winningTicketRedisKey(ticketId));
            return null;
        });
    }

    private void writeHash(PurchaseTicketView t, Duration ttl) {
        guarded(() -> {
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
            return null;
        });
    }

    private <T> T guarded(Supplier<T> call) {
        if (circuitBreaker == null) {
            return call.get();
        }
        try {
            return circuitBreaker.executeSupplier(call);
        } catch (CallNotPermittedException ex) {
            throw new DomainException(BusinessErrorCode.SYSTEM_BUSY, "缓存服务熔断中，请稍后再试", ex);
        }
    }

    private static String str(Object o) {
        return o == null ? "" : String.valueOf(o);
    }

    private static String emptyToNull(String s) {
        return (s == null || s.isBlank()) ? null : s;
    }
}
