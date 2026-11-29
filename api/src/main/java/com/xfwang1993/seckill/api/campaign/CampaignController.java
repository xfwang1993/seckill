package com.xfwang1993.seckill.api.campaign;

import com.xfwang1993.seckill.api.common.ApiId;
import com.xfwang1993.seckill.api.common.UtcMillis;
import com.xfwang1993.seckill.application.campaign.QueryCampaignUseCase;
import com.xfwang1993.seckill.domain.campaign.CampaignStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.List;

@RestController
@RequestMapping("/api/v1/campaigns")
public final class CampaignController {
    private final QueryCampaignUseCase query;

    public CampaignController(QueryCampaignUseCase query) {
        this.query = query;
    }

    public record CampaignList(List<CampaignSummary> items) { }
    public record CampaignSummary(String campaignId, String name, @UtcMillis Instant startTime,
                                  @UtcMillis Instant endTime, CampaignStatus status) { }
    public record CampaignDetail(String campaignId, String name, @UtcMillis Instant startTime, @UtcMillis Instant endTime,
                                 CampaignStatus status, List<QueryCampaignUseCase.CampaignSkuDetailView> skus) { }

    @GetMapping
    public CampaignList list() {
        return new CampaignList(query.listVisibleCampaigns().stream().map(c -> new CampaignSummary(
                Long.toString(c.campaignId()), c.name(), c.startTime(), c.endTime(), c.status())).toList());
    }

    @GetMapping("/{campaignId}")
    public CampaignDetail detail(@PathVariable String campaignId) {
        var c = query.getCampaignDetail(ApiId.parse(campaignId, "campaignId"));
        return new CampaignDetail(Long.toString(c.campaignId()), c.name(), c.startTime(), c.endTime(), c.status(), c.skus());
    }
}
