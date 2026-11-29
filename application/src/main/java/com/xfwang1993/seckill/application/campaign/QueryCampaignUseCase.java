package com.xfwang1993.seckill.application.campaign;

import com.xfwang1993.seckill.application.port.CampaignCachePort;
import com.xfwang1993.seckill.application.port.InventorySystemPort;
import com.xfwang1993.seckill.application.port.QuotaReservationPort;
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
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalInt;

/**
 * Use case for C-end public campaign listing and detail browsing (US4, FR-4, AC-21, F4, F12).
 */
public final class QueryCampaignUseCase {

    private final CampaignRepository campaignRepository;
    private final CampaignCachePort campaignCachePort;
    private final QuotaReservationPort quotaReservationPort;
    private final InventorySystemPort inventorySystemPort;
    private final Clock clock;

    public QueryCampaignUseCase(
            CampaignRepository campaignRepository,
            CampaignCachePort campaignCachePort,
            QuotaReservationPort quotaReservationPort,
            InventorySystemPort inventorySystemPort,
            Clock clock) {
        this.campaignRepository = Objects.requireNonNull(campaignRepository);
        this.campaignCachePort = Objects.requireNonNull(campaignCachePort);
        this.quotaReservationPort = Objects.requireNonNull(quotaReservationPort);
        this.inventorySystemPort = Objects.requireNonNull(inventorySystemPort);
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
     * Returns only {@code NOT_STARTED} and {@code IN_PROGRESS} campaigns (FR-4.1).
     */
    public List<CampaignSummaryView> listVisibleCampaigns() {
        Instant now = clock.instant();
        return campaignRepository.findVisibleForCend(now).stream()
                .filter(c -> c.isVisibleInCendListAt(now))
                .sorted(Comparator.comparing(Campaign::startTime).thenComparingLong(Campaign::campaignId))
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
     */
    public CampaignDetailView getCampaignDetail(long campaignId) {
        if (campaignId <= 0) {
            throw DomainException.invalidParameter("campaignId", "活动 ID 必须为正整数");
        }
        Instant now = clock.instant();
        Campaign campaign = campaignCachePort.getCampaignMetadata(
                        campaignId, now, () -> campaignRepository.findById(campaignId))
                .orElseThrow(() -> new DomainException(BusinessErrorCode.ACTIVITY_NOT_FOUND));

        CampaignStatus status = campaign.statusAt(now);
        if (status == CampaignStatus.CANCELED) {
            throw new DomainException(BusinessErrorCode.ACTIVITY_CANCELED);
        }

        List<String> skuIds = campaign.skus().stream().map(CampaignSku::skuId).toList();
        Map<String, InventorySystemPort.SkuDisplayInfo> displayInfoMap = loadSkuInfoWithDegradation(skuIds);

        List<CampaignSkuDetailView> skuViews = new ArrayList<>(campaign.skus().size());
        for (CampaignSku sku : campaign.skus()) {
            InventorySystemPort.SkuDisplayInfo info = displayInfoMap.get(sku.skuId());
            boolean degraded = (info == null || !info.exists());
            String skuName = degraded ? sku.skuId() : (info.skuName() != null && !info.skuName().isBlank() ? info.skuName() : sku.skuId());
            String imageUrl = degraded ? null : info.imageUrl();

            StockIndicator stockIndicator = campaignCachePort.getStockIndicator(
                    campaignId,
                    sku.skuId(),
                    () -> resolveLiveStockIndicator(campaignId, sku)
            );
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

    private StockIndicator resolveLiveStockIndicator(long campaignId, CampaignSku sku) {
        OptionalInt redisStock = quotaReservationPort.getCurrentStock(campaignId, sku.skuId());
        if (redisStock.isPresent()) {
            return StockIndicator.fromRemainingStock(redisStock.getAsInt());
        }
        return campaignRepository.findSku(campaignId, sku.skuId())
                .map(CampaignSku::stockIndicator)
                .orElseGet(sku::stockIndicator);
    }

    private Map<String, InventorySystemPort.SkuDisplayInfo> loadSkuInfoWithDegradation(List<String> skuIds) {
        try {
            return campaignCachePort.getSkuDisplayInfo(skuIds, inventorySystemPort::batchGetSkuInfo);
        } catch (RuntimeException ex) {
            // FR-4.6 graceful degradation: never block browsing when external SKU catalog is unavailable.
            return Map.of();
        }
    }
}
