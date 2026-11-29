package com.xfwang1993.seckill.application.port;

import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.campaign.StockIndicator;

import java.time.Instant;
import java.util.Collection;
import java.util.Map;
import java.util.Optional;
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

    void evictCampaignMetadata(long campaignId);

    StockIndicator getStockIndicator(long campaignId, String skuId, Supplier<StockIndicator> sourceLoader);

    void evictStockIndicator(long campaignId, String skuId);

    Map<String, InventorySystemPort.SkuDisplayInfo> getSkuDisplayInfo(
            Collection<String> skuIds,
            Function<Collection<String>, Map<String, InventorySystemPort.SkuDisplayInfo>> sourceLoader);
}
