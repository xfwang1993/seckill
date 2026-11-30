package com.xfwang1993.seckill.application.port;

import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.campaign.StockIndicator;

import java.time.Instant;
import java.util.Collection;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Local Caffeine L1 cache port with independent source refresh (no cross-node Pub/Sub):
 * - Campaign metadata bypasses Caffeine before T-5m lock (direct MySQL read per FR-3.5/F4) and caches 30 min once locked;
 * - Stock indicator caches 500 ms independently refreshing from Redis (<= 1s visibility, AC-21);
 * - SKU display info caches 30 min.
 */
public interface CampaignCachePort {

    Optional<Campaign> getCampaignMetadata(long campaignId, Instant serverNow, Supplier<Optional<Campaign>> dbLoader);

    /**
     * Non-loading lookup for locked campaign metadata already present in L1 cache (0 DB I/O).
     */
    default Optional<Campaign> getCachedCampaignMetadata(long campaignId, Instant serverNow) {
        return Optional.empty();
    }

    void evictCampaignMetadata(long campaignId);

    StockIndicator getStockIndicator(long campaignId, String skuId, Supplier<StockIndicator> sourceLoader);

    /**
     * Batched stock indicator lookup with 500ms fresh TTL and bounded grace fallback on Redis outage (T106, T130).
     */
    default Map<String, StockIndicator> getStockIndicators(
            long campaignId,
            Collection<String> skuIds,
            Function<Collection<String>, Map<String, StockIndicator>> batchLoader) {
        java.util.Map<String, StockIndicator> result = new java.util.LinkedHashMap<>();
        if (skuIds == null || skuIds.isEmpty()) {
            return result;
        }
        Map<String, StockIndicator> loaded = batchLoader.apply(skuIds);
        for (String skuId : skuIds) {
            StockIndicator indicator = loaded == null ? null : loaded.get(skuId);
            if (indicator != null) {
                result.put(skuId, indicator);
            }
        }
        return result;
    }

    /**
     * Reads a last-known stock indicator from the bounded grace cache during Redis outage (T106).
     */
    default Optional<StockIndicator> getGraceStockIndicator(long campaignId, String skuId) {
        return Optional.empty();
    }

    void evictStockIndicator(long campaignId, String skuId);

    /**
     * Short-TTL L1 cache of active buyer {@code userId}s (at most 100 per SKU per BR-5) to serve sold-out
     * duplicate detection without sending 50k QPS sell-out storms to MySQL (T094).
     */
    default Set<String> getActiveBuyerIds(long campaignId, String skuId, Supplier<Set<String>> dbLoader) {
        return dbLoader.get();
    }

    default void evictActiveBuyerIds(long campaignId, String skuId) {
    }

    Map<String, InventorySystemPort.SkuDisplayInfo> getSkuDisplayInfo(
            Collection<String> skuIds,
            Function<Collection<String>, Map<String, InventorySystemPort.SkuDisplayInfo>> sourceLoader);
}
