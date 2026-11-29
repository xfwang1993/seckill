package com.xfwang1993.seckill.infrastructure.cache;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.xfwang1993.seckill.application.port.CampaignCachePort;
import com.xfwang1993.seckill.application.port.InventorySystemPort;
import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.campaign.StockIndicator;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Local Caffeine L1 cache adapter with independent source refresh and ZERO cross-node Pub/Sub (T024, F4).
 *
 * <ul>
 *   <li>Campaign metadata: bypasses Caffeine and reads MySQL directly prior to T-5m lock (zero-delay 10-node
 *       consistency per FR-3.5 / AC-14 / AC-28); caches 30 min once T-5m locked (immutable during 50k peak).</li>
 *   <li>Stock indicator: 500 ms TTL refreshing independently from Redis (&lt;= 1s visibility per AC-21).</li>
 *   <li>SKU display info: 30 min TTL.</li>
 *   <li>Purchase tickets are NEVER cached in Caffeine L1.</li>
 * </ul>
 */
public final class CaffeineLocalCacheAdapter implements CampaignCachePort {

    private final Cache<Long, Campaign> lockedCampaignCache;
    private final Cache<String, StockIndicator> stockIndicatorCache;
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
    public void evictCampaignMetadata(long campaignId) {
        lockedCampaignCache.invalidate(campaignId);
    }

    @Override
    public StockIndicator getStockIndicator(long campaignId, String skuId, Supplier<StockIndicator> sourceLoader) {
        String key = campaignId + ":" + skuId;
        return stockIndicatorCache.get(key, k -> sourceLoader.get());
    }

    @Override
    public void evictStockIndicator(long campaignId, String skuId) {
        stockIndicatorCache.invalidate(campaignId + ":" + skuId);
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
            Map<String, InventorySystemPort.SkuDisplayInfo> fetched = sourceLoader.apply(misses);
            if (fetched != null) {
                for (Map.Entry<String, InventorySystemPort.SkuDisplayInfo> entry : fetched.entrySet()) {
                    if (entry.getValue() != null) {
                        skuDisplayInfoCache.put(entry.getKey(), entry.getValue());
                        result.put(entry.getKey(), entry.getValue());
                    }
                }
            }
        }
        return result;
    }
}
