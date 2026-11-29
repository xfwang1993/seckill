package com.xfwang1993.seckill.infrastructure.cache;

import com.xfwang1993.seckill.application.port.QuotaReservationPort;
import com.xfwang1993.seckill.domain.shared.BusinessKey;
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
import java.util.List;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalInt;

/**
 * Redis Cluster {@code {campaignId:skuId}}-colocated atomic Lua executor implementing stock pre-deduction,
 * reservation ledger tracking, rollback, cancel restoration, T-5m warm-up, and drift reconciliation (T032).
 */
public final class RedisQuotaReservationAdapter implements QuotaReservationPort {

    private static final long RESTORED_SET_TTL_SEC = Duration.ofDays(7).toSeconds();

    private final StringRedisTemplate redisTemplate;
    private final DefaultRedisScript<List> reserveScript;
    private final DefaultRedisScript<Long> rollbackScript;
    private final DefaultRedisScript<List> restoreScript;
    private final DefaultRedisScript<List> warmupScript;

    public RedisQuotaReservationAdapter(StringRedisTemplate redisTemplate) {
        this.redisTemplate = Objects.requireNonNull(redisTemplate);
        this.reserveScript = loadScript("lua/stock_reserve.lua", List.class);
        this.rollbackScript = loadScript("lua/stock_rollback.lua", Long.class);
        this.restoreScript = loadScript("lua/stock_restore.lua", List.class);
        this.warmupScript = loadScript("lua/stock_warmup.lua", List.class);
    }

    @Override
    @SuppressWarnings("unchecked")
    public ReserveResult reserveStock(long campaignId, String skuId, long ticketId, String userId, Instant now) {
        List<Object> res = redisTemplate.execute(
                reserveScript,
                List.of(BusinessKey.stockRedisKey(campaignId, skuId), BusinessKey.reservationRedisKey(campaignId, skuId)),
                Long.toString(ticketId),
                userId,
                Long.toString(now.toEpochMilli())
        );
        if (res == null || res.size() < 2) {
            throw new IllegalStateException("Empty Lua result from stock_reserve.lua");
        }
        boolean ok = ((Number) res.get(0)).longValue() == 1L;
        int remaining = ((Number) res.get(1)).intValue();
        return new ReserveResult(ok, remaining);
    }

    @Override
    public long rollbackReservation(long campaignId, String skuId, long ticketId) {
        Long result = redisTemplate.execute(
                rollbackScript,
                List.of(BusinessKey.stockRedisKey(campaignId, skuId), BusinessKey.reservationRedisKey(campaignId, skuId)),
                Long.toString(ticketId)
        );
        return result == null ? -1L : result;
    }

    @Override
    @SuppressWarnings("unchecked")
    public RestoreResult restoreCanceledStock(long campaignId, String skuId, long orderId, int totalStock) {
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
    }

    @Override
    public void warmupStock(long campaignId, String skuId, int totalStock, Duration ttl) {
        long ttlSec = Math.max(60L, ttl.toSeconds());
        redisTemplate.execute(
                warmupScript,
                List.of(BusinessKey.stockRedisKey(campaignId, skuId)),
                Integer.toString(totalStock),
                Long.toString(ttlSec),
                "WARMUP_NX",
                Integer.toString(totalStock)
        );
    }

    @Override
    @SuppressWarnings("unchecked")
    public boolean reconcileStock(long campaignId, String skuId, int observedStock, int observedInFlight, int mysqlRemaining) {
        List<Object> result = redisTemplate.execute(
                warmupScript,
                List.of(BusinessKey.stockRedisKey(campaignId, skuId), BusinessKey.reservationRedisKey(campaignId, skuId)),
                Integer.toString(mysqlRemaining), "0", "RECONCILE",
                Integer.toString(observedStock), Integer.toString(observedInFlight));
        return result != null && !result.isEmpty() && ((Number) result.getFirst()).longValue() == 1L;
    }

    @Override
    public OptionalInt getCurrentStock(long campaignId, String skuId) {
        String raw = redisTemplate.opsForValue().get(BusinessKey.stockRedisKey(campaignId, skuId));
        if (raw == null || raw.isBlank()) {
            return OptionalInt.empty();
        }
        return OptionalInt.of(Integer.parseInt(raw.trim()));
    }

    @Override
    public void removeReservation(long campaignId, String skuId, long ticketId) {
        redisTemplate.opsForHash().delete(BusinessKey.reservationRedisKey(campaignId, skuId), Long.toString(ticketId));
    }

    @Override
    public List<StaleReservation> findStaleReservations(Instant olderThan) {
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
            String skuId = tag.substring(colon + 1);
            Map<Object, Object> entries = redisTemplate.opsForHash().entries(resvKey);
            for (Map.Entry<Object, Object> e : entries.entrySet()) {
                long ticketId = Long.parseLong(String.valueOf(e.getKey()));
                String val = String.valueOf(e.getValue());
                int sep = val.lastIndexOf(':');
                if (sep <= 0) {
                    continue;
                }
                String userId = val.substring(0, sep);
                Instant reservedAt = Instant.ofEpochMilli(Long.parseLong(val.substring(sep + 1)));
                if (!reservedAt.isAfter(olderThan)) {
                    result.add(new StaleReservation(campaignId, skuId, ticketId, userId, reservedAt));
                }
            }
        }
        return result;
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
        Long size = redisTemplate.opsForHash().size(BusinessKey.reservationRedisKey(campaignId, skuId));
        return size == null ? 0 : size.intValue();
    }

    private static <T> DefaultRedisScript<T> loadScript(String path, Class<T> resultType) {
        DefaultRedisScript<T> script = new DefaultRedisScript<>();
        script.setLocation(new ClassPathResource(path));
        script.setResultType(resultType);
        return script;
    }
}
