package com.xfwang1993.seckill.application.campaign;

import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.campaign.CampaignRepository;
import com.xfwang1993.seckill.domain.campaign.CampaignSku;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Use case for ops inventory query by mandatory {@code campaignId} and optional {@code skuId} filter (US3, FR-14, AC-25).
 * Reads directly from authoritative MySQL PK scan (zero cache delay, <= 1s visibility).
 */
public final class QueryCampaignInventoryUseCase {

    private final CampaignRepository campaignRepository;

    public QueryCampaignInventoryUseCase(CampaignRepository campaignRepository) {
        this.campaignRepository = Objects.requireNonNull(campaignRepository);
    }

    public record InventorySnapshotView(int totalStock, int soldStock, int pendingStock, int remainingStock) {
    }

    public record SkuInventoryItemView(String skuId, int totalStock, int soldStock, int pendingStock, int remainingStock) {
    }

    public record Result(
            long campaignId,
            InventorySnapshotView summary,
            List<SkuInventoryItemView> items
    ) {
    }

    public Result execute(long campaignId, String optionalSkuId) {
        if (campaignId <= 0) {
            throw DomainException.invalidParameter("campaignId", "活动 ID 必须为正整数");
        }
        Campaign campaign = campaignRepository.findById(campaignId)
                .orElseThrow(() -> new DomainException(BusinessErrorCode.ACTIVITY_NOT_FOUND));

        List<CampaignSku> allSkus = campaignRepository.findSkusByCampaignId(campaignId);
        List<CampaignSku> selected;
        if (optionalSkuId != null && !optionalSkuId.isBlank()) {
            String trimmed = optionalSkuId.trim();
            CampaignSku match = allSkus.stream()
                    .filter(s -> s.skuId().equals(trimmed))
                    .findFirst()
                    .orElseThrow(() -> new DomainException(BusinessErrorCode.SKU_NOT_IN_ACTIVITY));
            selected = List.of(match);
        } else {
            selected = allSkus.isEmpty() ? campaign.skus() : allSkus;
        }

        int total = 0;
        int sold = 0;
        int pending = 0;
        int remaining = 0;
        List<SkuInventoryItemView> items = new ArrayList<>(selected.size());
        for (CampaignSku sku : selected) {
            total += sku.totalStock();
            sold += sku.soldStock();
            pending += sku.pendingStock();
            remaining += sku.remainingStock();
            items.add(new SkuInventoryItemView(
                    sku.skuId(),
                    sku.totalStock(),
                    sku.soldStock(),
                    sku.pendingStock(),
                    sku.remainingStock()
            ));
        }

        return new Result(campaignId, new InventorySnapshotView(total, sold, pending, remaining), items);
    }
}
