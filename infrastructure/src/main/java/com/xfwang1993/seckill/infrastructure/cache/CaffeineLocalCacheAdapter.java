package com.xfwang1993.seckill.infrastructure.cache;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.xfwang1993.seckill.application.port.CampaignCachePort;
import com.xfwang1993.seckill.application.port.InventorySystemPort;
import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.campaign.StockIndicator;
import com.xfwang1993.seckill.domain.shared.BusinessKey;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Local Caffeine L1 cache adapter with independent source refresh and ZERO cross-node Pub/Sub (T024, T106, F4).
 *
 * <ul>
 *   <li>Campaign metadata: bypasses Caffeine and reads MySQL directly prior to T-5m lock (zero-delay 10-node
 *       consistency per FR-3.5 / AC-14 / AC-28); caches 30 min once T-5m locked (immutable during 50k peak).</li>
 *   <li>Stock indicator: 500 ms TTL refreshing independently from Redis (&lt;= 1s visibility per AC-21), paired
 *       with a bounded grace cache preserving last-known indicators during Redis outages (T106).</li>
 *   <li>SKU display info: 30 min TTL; preserves cached hits if downstream catalog fails on partial misses.</li>
 *   <li>Active buyer IDs: 500 ms TTL per SKU (&lt;= 100 IDs/SKU per BR-5) to bound DB lookups on sold-out dedup.</li>
 *   <li>Purchase tickets are NEVER cached in Caffeine L1.</li>
 * </ul>
 */
public final class CaffeineLocalCacheAdapter implements CampaignCachePort {

    private static final Duration STOCK_GRACE_TTL = Duration.ofMinutes(5);
    private static final Duration ACTIVE_BUYERS_TTL = Duration.ofMillis(500);

    private final Cache<Long, Campaign> lockedCampaignCache;
    private final Cache<String, StockIndicator> stockIndicatorCache;
    private final Cache<String, StockIndicator> stockIndicatorGraceCache;
    private final Cache<String, Set<String>> activeBuyerIdsCache;
    private final Cache<String, InventorySystemPort.SkuDisplayInfo> skuDisplayInfoCache;

    public CaffeineLocalCacheAdapter() {
        this(500, Duration.ofMinutes(30), 2000, Duration.ofMillis(500), 10_000, Duration.ofMinutes(30));
    }

    public CaffeineLocalCacheAdapter(
            long campaignMaxSize,
            Duration campaignLockedTtl,
            long stockIndicatorMaxSize,
            Duration stockIndicatorTtl,
            long skuInfoMaxSize,
            Duration skuInfoTtl) {
        this.lockedCampaignCache = Caffeine.newBuilder()
                .maximumSize(campaignMaxSize)
                .expireAfterWrite(campaignLockedTtl)
                .build();
        this.stockIndicatorCache = Caffeine.newBuilder()
                .maximumSize(stockIndicatorMaxSize)
                .expireAfterWrite(stockIndicatorTtl)
                .build();
        this.stockIndicatorGraceCache = Caffeine.newBuilder()
                .maximumSize(stockIndicatorMaxSize)
                .expireAfterWrite(STOCK_GRACE_TTL)
                .build();
        this.activeBuyerIdsCache = Caffeine.newBuilder()
                .maximumSize(stockIndicatorMaxSize)
                .expireAfterWrite(ACTIVE_BUYERS_TTL)
                .build();
        this.skuDisplayInfoCache = Caffeine.newBuilder()
                .maximumSize(skuInfoMaxSize)
                .expireAfterWrite(skuInfoTtl)
                .build();
    }

    @Override
    public Optional<Campaign> getCampaignMetadata(long campaignId, Instant serverNow, Supplier<Optional<Campaign>> dbLoader) {
        Campaign cached = lockedCampaignCache.getIfPresent(campaignId);
        if (cached != null) {
            return Optional.of(cached);
        }
        Optional<Campaign> loaded = dbLoader.get();
        // F4: Cache in Caffeine ONLY once campaign enters T-5m immutable lock window (or is canceled).
        if (loaded.isPresent() && loaded.get().isLockedAt(serverNow)) {
            lockedCampaignCache.put(campaignId, loaded.get());
        }
        return loaded;
    }

    @Override
    public Optional<Campaign> getCachedCampaignMetadata(long campaignId, Instant serverNow) {
        return Optional.ofNullable(lockedCampaignCache.getIfPresent(campaignId));
    }

    @Override
    public void evictCampaignMetadata(long campaignId) {
        lockedCampaignCache.invalidate(campaignId);
    }

    @Override
    public StockIndicator getStockIndicator(long campaignId, String skuId, Supplier<StockIndicator> sourceLoader) {
        String key = skuCacheKey(campaignId, skuId);
        StockIndicator fresh = stockIndicatorCache.getIfPresent(key);
        if (fresh != null) {
            return fresh;
        }
        try {
            StockIndicator loaded = sourceLoader.get();
            if (loaded != null) {
                stockIndicatorCache.put(key, loaded);
                stockIndicatorGraceCache.put(key, loaded);
                return loaded;
            }
        } catch (RuntimeException ex) {
            StockIndicator grace = stockIndicatorGraceCache.getIfPresent(key);
            if (grace != null) {
                return grace;
            }
            throw ex;
        }
        return StockIndicator.SOLD_OUT;
    }

    @Override
    public Map<String, StockIndicator> getStockIndicators(
            long campaignId,
            Collection<String> skuIds,
            Function<Collection<String>, Map<String, StockIndicator>> batchLoader) {
        Map<String, StockIndicator> result = new LinkedHashMap<>();
        if (skuIds == null || skuIds.isEmpty()) {
            return result;
        }
        List<String> misses = new ArrayList<>();
        for (String skuId : skuIds) {
            StockIndicator fresh = stockIndicatorCache.getIfPresent(skuCacheKey(campaignId, skuId));
            if (fresh != null) {
                result.put(skuId, fresh);
            } else {
                misses.add(skuId);
            }
        }
        if (!misses.isEmpty()) {
            try {
                Map<String, StockIndicator> loaded = batchLoader.apply(misses);
                if (loaded != null) {
                    for (String skuId : misses) {
                        StockIndicator indicator = loaded.get(skuId);
                        if (indicator != null) {
                            String key = skuCacheKey(campaignId, skuId);
                            stockIndicatorCache.put(key, indicator);
                            stockIndicatorGraceCache.put(key, indicator);
                            result.put(skuId, indicator);
                        }
                    }
                }
            } catch (RuntimeException ex) {
                // T106: Serve last-known indicators from bounded grace cache without poisoning fresh TTL cache.
                for (String skuId : misses) {
                    StockIndicator grace = stockIndicatorGraceCache.getIfPresent(skuCacheKey(campaignId, skuId));
                    if (grace != null) {
                        result.put(skuId, grace);
                    }
                }
            }
        }
        return result;
    }

    @Override
    public Optional<StockIndicator> getGraceStockIndicator(long campaignId, String skuId) {
        return Optional.ofNullable(stockIndicatorGraceCache.getIfPresent(skuCacheKey(campaignId, skuId)));
    }

    @Override
    public void evictStockIndicator(long campaignId, String skuId) {
        stockIndicatorCache.invalidate(skuCacheKey(campaignId, skuId));
    }

    @Override
    public Set<String> getActiveBuyerIds(long campaignId, String skuId, Supplier<Set<String>> dbLoader) {
        String key = skuCacheKey(campaignId, skuId);
        Set<String> cached = activeBuyerIdsCache.getIfPresent(key);
        if (cached != null) {
            return cached;
        }
        Set<String> loaded = Set.copyOf(dbLoader.get());
        activeBuyerIdsCache.put(key, loaded);
        return loaded;
    }

    @Override
    public void evictActiveBuyerIds(long campaignId, String skuId) {
        activeBuyerIdsCache.invalidate(skuCacheKey(campaignId, skuId));
    }

    @Override
    public Map<String, InventorySystemPort.SkuDisplayInfo> getSkuDisplayInfo(
            Collection<String> skuIds,
            Function<Collection<String>, Map<String, InventorySystemPort.SkuDisplayInfo>> sourceLoader) {
        Map<String, InventorySystemPort.SkuDisplayInfo> result = new LinkedHashMap<>();
        List<String> misses = new ArrayList<>();
        for (String skuId : skuIds) {
            InventorySystemPort.SkuDisplayInfo cached = skuDisplayInfoCache.getIfPresent(skuId);
            if (cached != null) {
                result.put(skuId, cached);
            } else {
                misses.add(skuId);
            }
        }
        if (!misses.isEmpty()) {
            try {
                Map<String, InventorySystemPort.SkuDisplayInfo> fetched = sourceLoader.apply(misses);
                if (fetched != null) {
                    for (Map.Entry<String, InventorySystemPort.SkuDisplayInfo> entry : fetched.entrySet()) {
                        if (entry.getValue() != null) {
                            skuDisplayInfoCache.put(entry.getKey(), entry.getValue());
                            result.put(entry.getKey(), entry.getValue());
                        }
                    }
                }
            } catch (RuntimeException ignored) {
                // T106 / FR-4.6: preserve already-cached SKU info hits when downstream catalog fails on misses.
            }
        }
        return result;
    }

    private static String skuCacheKey(long campaignId, String skuId) {
        return campaignId + ":" + BusinessKey.encodeComponent(skuId);
    }
}
