package com.xfwang1993.seckill.infrastructure.cache;

import com.xfwang1993.seckill.application.port.QuotaReservationPort;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.BusinessKey;
import com.xfwang1993.seckill.domain.shared.DomainException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.connection.RedisClusterConnection;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.Set;
import java.util.function.Supplier;

/**
 * Redis Cluster {@code {campaignId:skuId}}-colocated atomic Lua executor implementing stock pre-deduction,
 * reservation ledger tracking, rollback, cancel restoration, T-5m warm-up, drift reconciliation,
 * batched MGET stock lookup, and Resilience4j circuit breaker protection (T032, T126, T130).
 */
public final class RedisQuotaReservationAdapter implements QuotaReservationPort {

    private static final long RESTORED_SET_TTL_SEC = Duration.ofDays(7).toSeconds();

    private final StringRedisTemplate redisTemplate;
    private final CircuitBreaker circuitBreaker;
    private final DefaultRedisScript<List> reserveScript;
    private final DefaultRedisScript<Long> rollbackScript;
    private final DefaultRedisScript<List> restoreScript;
    private final DefaultRedisScript<List> warmupScript;

    public RedisQuotaReservationAdapter(StringRedisTemplate redisTemplate) {
        this(redisTemplate, null);
    }

    public RedisQuotaReservationAdapter(StringRedisTemplate redisTemplate, CircuitBreaker circuitBreaker) {
        this.redisTemplate = Objects.requireNonNull(redisTemplate);
        this.circuitBreaker = circuitBreaker;
        this.reserveScript = loadScript("lua/stock_reserve.lua", List.class);
        this.rollbackScript = loadScript("lua/stock_rollback.lua", Long.class);
        this.restoreScript = loadScript("lua/stock_restore.lua", List.class);
        this.warmupScript = loadScript("lua/stock_warmup.lua", List.class);
    }

    @Override
    @SuppressWarnings("unchecked")
    public ReserveResult reserveStock(long campaignId, String skuId, long ticketId, String userId, Instant now) {
        return guarded(() -> {
            List<Object> res = redisTemplate.execute(
                    reserveScript,
                    List.of(BusinessKey.stockRedisKey(campaignId, skuId), BusinessKey.reservationRedisKey(campaignId, skuId)),
                    Long.toString(ticketId),
                    BusinessKey.encodeComponent(userId),
                    Long.toString(now.toEpochMilli())
            );
            if (res == null || res.size() < 2) {
                throw new IllegalStateException("Empty Lua result from stock_reserve.lua");
            }
            boolean ok = ((Number) res.get(0)).longValue() == 1L;
            int remaining = ((Number) res.get(1)).intValue();
            return new ReserveResult(ok, remaining);
        });
    }

    @Override
    public long rollbackReservation(long campaignId, String skuId, long ticketId) {
        return guarded(() -> {
            Long result = redisTemplate.execute(
                    rollbackScript,
                    List.of(BusinessKey.stockRedisKey(campaignId, skuId), BusinessKey.reservationRedisKey(campaignId, skuId)),
                    Long.toString(ticketId)
            );
            return result == null ? -1L : result;
        });
    }

    @Override
    @SuppressWarnings("unchecked")
    public RestoreResult restoreCanceledStock(long campaignId, String skuId, long orderId, int totalStock) {
        return guarded(() -> {
            List<Object> res = redisTemplate.execute(
                    restoreScript,
                    List.of(BusinessKey.stockRedisKey(campaignId, skuId), BusinessKey.restoredSetRedisKey(campaignId, skuId)),
                    Long.toString(orderId),
                    Integer.toString(totalStock),
                    Long.toString(RESTORED_SET_TTL_SEC)
            );
            if (res == null || res.size() < 2) {
                throw new IllegalStateException("Empty Lua result from stock_restore.lua");
            }
            boolean restored = ((Number) res.get(0)).longValue() == 1L;
            int stockAfter = ((Number) res.get(1)).intValue();
            return new RestoreResult(restored, stockAfter);
        });
    }

    @Override
    public void warmupStock(long campaignId, String skuId, int totalStock, Duration ttl) {
        guarded(() -> {
            long ttlSec = Math.max(60L, ttl.toSeconds());
            redisTemplate.execute(
                    warmupScript,
                    List.of(BusinessKey.stockRedisKey(campaignId, skuId)),
                    Integer.toString(totalStock),
                    Long.toString(ttlSec),
                    "WARMUP_NX",
                    Integer.toString(totalStock)
            );
            return null;
        });
    }

    @Override
    @SuppressWarnings("unchecked")
    public boolean reconcileStock(long campaignId, String skuId, int observedStock, int observedInFlight, int mysqlRemaining) {
        return guarded(() -> {
            List<Object> result = redisTemplate.execute(
                    warmupScript,
                    List.of(BusinessKey.stockRedisKey(campaignId, skuId), BusinessKey.reservationRedisKey(campaignId, skuId)),
                    Integer.toString(mysqlRemaining), "0", "RECONCILE",
                    Integer.toString(observedStock), Integer.toString(observedInFlight));
            return result != null && !result.isEmpty() && ((Number) result.getFirst()).longValue() == 1L;
        });
    }

    @Override
    public OptionalInt getCurrentStock(long campaignId, String skuId) {
        return guarded(() -> {
            String raw = redisTemplate.opsForValue().get(BusinessKey.stockRedisKey(campaignId, skuId));
            if (raw == null || raw.isBlank()) {
                return OptionalInt.empty();
            }
            return OptionalInt.of(Integer.parseInt(raw.trim()));
        });
    }

    @Override
    public Map<String, Integer> getCurrentStocks(long campaignId, Collection<String> skuIds) {
        if (skuIds == null || skuIds.isEmpty()) {
            return Map.of();
        }
        return guarded(() -> {
            List<String> orderedSkuIds = new ArrayList<>(skuIds);
            List<String> keys = new ArrayList<>(orderedSkuIds.size());
            for (String skuId : orderedSkuIds) {
                keys.add(BusinessKey.stockRedisKey(campaignId, skuId));
            }
            List<String> values = redisTemplate.opsForValue().multiGet(keys);
            Map<String, Integer> result = new LinkedHashMap<>();
            if (values == null) {
                return result;
            }
            for (int i = 0; i < orderedSkuIds.size() && i < values.size(); i++) {
                String raw = values.get(i);
                if (raw != null && !raw.isBlank()) {
                    result.put(orderedSkuIds.get(i), Integer.parseInt(raw.trim()));
                }
            }
            return result;
        });
    }

    @Override
    public void removeReservation(long campaignId, String skuId, long ticketId) {
        guarded(() -> {
            redisTemplate.opsForHash().delete(BusinessKey.reservationRedisKey(campaignId, skuId), Long.toString(ticketId));
            return null;
        });
    }

    @Override
    public List<StaleReservation> findStaleReservations(Instant olderThan) {
        return guarded(() -> {
            List<StaleReservation> result = new ArrayList<>();
            for (String resvKey : reservationKeys()) {
                int openBrace = resvKey.indexOf('{');
                int closeBrace = resvKey.lastIndexOf('}');
                if (openBrace < 0 || closeBrace <= openBrace) {
                    continue;
                }
                String tag = resvKey.substring(openBrace + 1, closeBrace);
                int colon = tag.indexOf(':');
                if (colon <= 0) {
                    continue;
                }
                long campaignId = Long.parseLong(tag.substring(0, colon));
                String skuId = BusinessKey.decodeComponent(tag.substring(colon + 1));
                Map<Object, Object> entries = redisTemplate.opsForHash().entries(resvKey);
                for (Map.Entry<Object, Object> e : entries.entrySet()) {
                    long ticketId = Long.parseLong(String.valueOf(e.getKey()));
                    String val = String.valueOf(e.getValue());
                    int sep = val.lastIndexOf(':');
                    if (sep <= 0) {
                        continue;
                    }
                    String userId = BusinessKey.decodeComponent(val.substring(0, sep));
                    Instant reservedAt = Instant.ofEpochMilli(Long.parseLong(val.substring(sep + 1)));
                    if (!reservedAt.isAfter(olderThan)) {
                        result.add(new StaleReservation(campaignId, skuId, ticketId, userId, reservedAt));
                    }
                }
            }
            return result;
        });
    }

    private Set<String> reservationKeys() {
        ScanOptions options = ScanOptions.scanOptions().match("seckill:resv:{*}").count(200).build();
        Set<String> keys = new LinkedHashSet<>();
        try (RedisConnection connection = Objects.requireNonNull(redisTemplate.getConnectionFactory()).getConnection()) {
            if (connection instanceof RedisClusterConnection cluster) {
                for (var primary : cluster.clusterCommands().clusterGetMasterReplicaMap().keySet()) {
                    collectKeys(cluster.scan(primary, options), keys);
                }
            } else {
                collectKeys(connection.keyCommands().scan(options), keys);
            }
        }
        return keys;
    }

    private static void collectKeys(Cursor<byte[]> scan, Set<String> keys) {
        try (scan) {
            scan.forEachRemaining(key -> keys.add(new String(key, StandardCharsets.UTF_8)));
        }
    }

    @Override
    public int countInFlightReservations(long campaignId, String skuId) {
        return guarded(() -> {
            Long size = redisTemplate.opsForHash().size(BusinessKey.reservationRedisKey(campaignId, skuId));
            return size == null ? 0 : size.intValue();
        });
    }

    @Override
    public List<Long> findReservationTicketIds(long campaignId, String skuId) {
        return guarded(() -> {
            Set<Object> fields = redisTemplate.opsForHash().keys(BusinessKey.reservationRedisKey(campaignId, skuId));
            if (fields == null || fields.isEmpty()) {
                return List.of();
            }
            List<Long> ids = new ArrayList<>(fields.size());
            for (Object f : fields) {
                try {
                    ids.add(Long.parseLong(String.valueOf(f)));
                } catch (NumberFormatException ignored) {
                    // Ignore malformed hash field.
                }
            }
            return ids;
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

    private static <T> DefaultRedisScript<T> loadScript(String path, Class<T> resultType) {
        DefaultRedisScript<T> script = new DefaultRedisScript<>();
        script.setLocation(new ClassPathResource(path));
        script.setResultType(resultType);
        return script;
    }
}
