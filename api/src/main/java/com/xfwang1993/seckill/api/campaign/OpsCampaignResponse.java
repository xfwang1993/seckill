package com.xfwang1993.seckill.api.campaign;

import com.xfwang1993.seckill.api.common.UtcMillis;
import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.campaign.CampaignStatus;

import java.time.Instant;
import java.util.List;

public record OpsCampaignResponse(String campaignId, String name, @UtcMillis Instant startTime,
                                  @UtcMillis Instant endTime, CampaignStatus status, long version, List<Sku> skus) {
    public record Sku(String skuId, String activityPrice, int perUserLimit, int totalStock) { }

    static OpsCampaignResponse from(Campaign campaign, Instant now) {
        List<Sku> skus = campaign.skus().stream().map(sku -> new Sku(sku.skuId(),
                sku.activityPrice().toPlainString(), sku.perUserLimit(), sku.totalStock())).toList();
        return new OpsCampaignResponse(Long.toString(campaign.campaignId()), campaign.name(), campaign.startTime(),
                campaign.endTime(), campaign.statusAt(now), campaign.version(), skus);
    }
}
