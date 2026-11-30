package com.xfwang1993.seckill.application.campaign;

import com.xfwang1993.seckill.application.port.CampaignCachePort;
import com.xfwang1993.seckill.application.port.InventorySystemPort;
import com.xfwang1993.seckill.application.port.QuotaReservationPort;
import com.xfwang1993.seckill.application.port.ReadRoutingPort;
import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.campaign.CampaignRepository;
import com.xfwang1993.seckill.domain.campaign.CampaignSku;
import com.xfwang1993.seckill.domain.campaign.CampaignStatus;
import com.xfwang1993.seckill.domain.campaign.StockIndicator;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Use case for C-end public campaign listing and detail browsing (US4, FR-4, AC-21, F4, F12, T106, T120, T130).
 */
public final class QueryCampaignUseCase {

    private final CampaignRepository campaignRepository;
    private final CampaignCachePort campaignCachePort;
    private final QuotaReservationPort quotaReservationPort;
    private final InventorySystemPort inventorySystemPort;
    private final ReadRoutingPort readRoutingPort;
    private final Clock clock;

    public QueryCampaignUseCase(
            CampaignRepository campaignRepository,
            CampaignCachePort campaignCachePort,
            QuotaReservationPort quotaReservationPort,
            InventorySystemPort inventorySystemPort,
            Clock clock) {
        this(campaignRepository, campaignCachePort, quotaReservationPort, inventorySystemPort, ReadRoutingPort.DIRECT, clock);
    }

    public QueryCampaignUseCase(
            CampaignRepository campaignRepository,
            CampaignCachePort campaignCachePort,
            QuotaReservationPort quotaReservationPort,
            InventorySystemPort inventorySystemPort,
            ReadRoutingPort readRoutingPort,
            Clock clock) {
        this.campaignRepository = Objects.requireNonNull(campaignRepository);
        this.campaignCachePort = Objects.requireNonNull(campaignCachePort);
        this.quotaReservationPort = Objects.requireNonNull(quotaReservationPort);
        this.inventorySystemPort = Objects.requireNonNull(inventorySystemPort);
        this.readRoutingPort = readRoutingPort == null ? ReadRoutingPort.DIRECT : readRoutingPort;
        this.clock = Objects.requireNonNull(clock);
    }

    public record CampaignSummaryView(
            long campaignId,
            String name,
            Instant startTime,
            Instant endTime,
            CampaignStatus status
    ) {
    }

    public record CampaignSkuDetailView(
            String skuId,
            String skuName,
            String imageUrl,
            String activityPrice,
            int perUserLimit,
            StockIndicator stockStatus,
            boolean skuInfoDegraded
    ) {
    }

    public record CampaignDetailView(
            long campaignId,
            String name,
            Instant startTime,
            Instant endTime,
            CampaignStatus status,
            List<CampaignSkuDetailView> skus
    ) {
    }

    /**
     * Returns only {@code NOT_STARTED} and {@code IN_PROGRESS} campaigns using lightweight summary projection
     * without N+1 SKU loading (FR-4.1, T120).
     */
    public List<CampaignSummaryView> listVisibleCampaigns() {
        Instant now = clock.instant();
        return readRoutingPort.executeReadOnlyFallbackEligible(() ->
                campaignRepository.findVisibleSummariesForCend(now)).stream()
                .filter(c -> c.isVisibleInCendListAt(now))
                .sorted(Comparator.comparing(CampaignRepository.CampaignSummary::startTime)
                        .thenComparingLong(CampaignRepository.CampaignSummary::campaignId))
                .map(c -> new CampaignSummaryView(
                        c.campaignId(),
                        c.name(),
                        c.startTime(),
                        c.endTime(),
                        c.statusAt(now)))
                .toList();
    }

    /**
     * Returns campaign detail for NOT_STARTED / IN_PROGRESS / ENDED (F12);
     * throws {@code ACTIVITY_NOT_FOUND} (404) if absent and {@code ACTIVITY_CANCELED} (410) if canceled (FR-4.5).
     * Batches Redis stock MGET + single MySQL fallback to avoid N+1 amplification (T130) and degrades to
     * bounded grace cache / metadata during Redis outages (T106).
     */
    public CampaignDetailView getCampaignDetail(long campaignId) {
        if (campaignId <= 0) {
            throw DomainException.invalidParameter("campaignId", "活动 ID 必须为正整数");
        }
        Instant now = clock.instant();
        Campaign campaign = campaignCachePort.getCampaignMetadata(
                        campaignId, now, () -> readRoutingPort.executeReadOnlyFallbackEligible(
                                () -> campaignRepository.findById(campaignId)))
                .orElseThrow(() -> new DomainException(BusinessErrorCode.ACTIVITY_NOT_FOUND));

        CampaignStatus status = campaign.statusAt(now);
        if (status == CampaignStatus.CANCELED) {
            throw new DomainException(BusinessErrorCode.ACTIVITY_CANCELED);
        }

        List<String> skuIds = campaign.skus().stream().map(CampaignSku::skuId).toList();
        Map<String, InventorySystemPort.SkuDisplayInfo> displayInfoMap = loadSkuInfoWithDegradation(skuIds);
        Map<String, StockIndicator> stockIndicators = resolveAllStockIndicators(campaign, status, now, skuIds);

        List<CampaignSkuDetailView> skuViews = new ArrayList<>(campaign.skus().size());
        for (CampaignSku sku : campaign.skus()) {
            InventorySystemPort.SkuDisplayInfo info = displayInfoMap.get(sku.skuId());
            boolean degraded = (info == null || !info.exists());
            String skuName = degraded ? sku.skuId() : (info.skuName() != null && !info.skuName().isBlank() ? info.skuName() : sku.skuId());
            String imageUrl = degraded ? null : info.imageUrl();

            StockIndicator stockIndicator = stockIndicators.getOrDefault(sku.skuId(), sku.stockIndicator());
            skuViews.add(new CampaignSkuDetailView(
                    sku.skuId(),
                    skuName,
                    imageUrl,
                    sku.activityPrice().toPlainString(),
                    sku.perUserLimit(),
                    stockIndicator,
                    degraded
            ));
        }

        return new CampaignDetailView(
                campaign.campaignId(),
                campaign.name(),
                campaign.startTime(),
                campaign.endTime(),
                status,
                skuViews
        );
    }

    private Map<String, StockIndicator> resolveAllStockIndicators(
            Campaign campaign,
            CampaignStatus status,
            Instant now,
            List<String> skuIds) {
        // Pre-T-5m NOT_STARTED campaigns were just loaded fresh from MySQL (bypassing Caffeine);
        // derive indicator directly without 300 Redis + 300 MySQL queries (T130).
        if (status == CampaignStatus.NOT_STARTED && !campaign.isLockedAt(now)) {
            Map<String, StockIndicator> direct = new LinkedHashMap<>(campaign.skus().size());
            for (CampaignSku sku : campaign.skus()) {
                direct.put(sku.skuId(), sku.stockIndicator());
            }
            return direct;
        }
        try {
            Map<String, StockIndicator> resolved = campaignCachePort.getStockIndicators(
                    campaign.campaignId(),
                    skuIds,
                    missIds -> loadBatchStockIndicatorsFromSources(campaign, missIds));
            return resolved == null ? Map.of() : resolved;
        } catch (RuntimeException ex) {
            // T106 fallback if a non-grace cache adapter propagates Redis outage: serve grace cache or metadata snapshot.
            Map<String, StockIndicator> fallback = new LinkedHashMap<>(campaign.skus().size());
            for (CampaignSku sku : campaign.skus()) {
                StockIndicator indicator = campaignCachePort.getGraceStockIndicator(campaign.campaignId(), sku.skuId())
                        .orElseGet(sku::stockIndicator);
                fallback.put(sku.skuId(), indicator);
            }
            return fallback;
        }
    }

    private Map<String, StockIndicator> loadBatchStockIndicatorsFromSources(Campaign campaign, Collection<String> missSkuIds) {
        long campaignId = campaign.campaignId();
        // Let Redis outage exceptions propagate to CampaignCachePort so bounded grace cache serves last-known state (T106).
        Map<String, Integer> redisStocks = quotaReservationPort.getCurrentStocks(campaignId, missSkuIds);
        Map<String, StockIndicator> result = new LinkedHashMap<>(missSkuIds.size());
        List<String> missingInRedis = new ArrayList<>();
        for (String skuId : missSkuIds) {
            Integer stock = redisStocks == null ? null : redisStocks.get(skuId);
            if (stock != null) {
                result.put(skuId, StockIndicator.fromRemainingStock(stock));
            } else {
                missingInRedis.add(skuId);
            }
        }
        if (!missingInRedis.isEmpty()) {
            // T130: Single campaign-wide SKU query instead of up to 300 sequential findSku queries.
            Map<String, CampaignSku> dbSkus = new HashMap<>();
            if (missingInRedis.size() == 1) {
                readRoutingPort.executeReadOnlyFallbackEligible(() ->
                                campaignRepository.findSku(campaignId, missingInRedis.getFirst()))
                        .ifPresent(s -> dbSkus.put(s.skuId(), s));
            } else {
                for (CampaignSku s : readRoutingPort.executeReadOnlyFallbackEligible(
                        () -> campaignRepository.findSkusByCampaignId(campaignId))) {
                    dbSkus.put(s.skuId(), s);
                }
            }
            for (String skuId : missingInRedis) {
                CampaignSku dbSku = dbSkus.get(skuId);
                if (dbSku != null) {
                    result.put(skuId, dbSku.stockIndicator());
                } else {
                    campaign.findSku(skuId).ifPresent(s -> result.put(skuId, s.stockIndicator()));
                }
            }
        }
        return result;
    }

    private Map<String, InventorySystemPort.SkuDisplayInfo> loadSkuInfoWithDegradation(List<String> skuIds) {
        try {
            Map<String, InventorySystemPort.SkuDisplayInfo> loaded =
                    campaignCachePort.getSkuDisplayInfo(skuIds, inventorySystemPort::batchGetSkuInfo);
            return loaded == null ? Map.of() : loaded;
        } catch (RuntimeException ex) {
            // FR-4.6 graceful degradation: never block browsing when external SKU catalog is unavailable.
            return Map.of();
        }
    }
}
