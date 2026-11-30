package com.xfwang1993.seckill.api.campaign;

import com.xfwang1993.seckill.api.common.ApiTestSupport;
import com.xfwang1993.seckill.application.campaign.QueryCampaignUseCase;
import com.xfwang1993.seckill.domain.campaign.CampaignStatus;
import com.xfwang1993.seckill.domain.campaign.StockIndicator;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Instant;
import java.util.List;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class CampaignControllerTest {
    private final QueryCampaignUseCase query = mock();
    private final MockMvc mvc = ApiTestSupport.http(new CampaignController(query)).build();

    @Test
    void anonymousBrowseDoesNotExposeInventoryCounts() throws Exception {
        Instant start = Instant.parse("2030-05-01T00:00:00Z");
        Instant end = start.plusSeconds(60);
        var sku = new QueryCampaignUseCase.CampaignSkuDetailView("sku", "sku", null, "0.10", 1, StockIndicator.SOLD_OUT, true);
        when(query.listVisibleCampaigns()).thenReturn(List.of(new QueryCampaignUseCase.CampaignSummaryView(
                11, "sale", start, end, CampaignStatus.IN_PROGRESS)));
        when(query.getCampaignDetail(12)).thenReturn(new QueryCampaignUseCase.CampaignDetailView(
                12, "finished", start, end, CampaignStatus.ENDED, List.of(sku)));
        mvc.perform(get("/api/v1/campaigns")).andExpect(status().isOk()).andExpect(jsonPath("$.items[0].campaignId").value("11"));
        mvc.perform(get("/api/v1/campaigns/12")).andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("ENDED"))
                .andExpect(jsonPath("$.skus[0].stockStatus").value("SOLD_OUT"))
                .andExpect(jsonPath("$.skus[0].skuInfoDegraded").value(true))
                .andExpect(jsonPath("$.skus[0].totalStock").doesNotExist())
                .andExpect(jsonPath("$.skus[0].remainingStock").doesNotExist());
    }

    @Test
    void missingAndCanceledHaveDifferentStatuses() throws Exception {
        when(query.getCampaignDetail(1)).thenThrow(new DomainException(BusinessErrorCode.ACTIVITY_NOT_FOUND));
        when(query.getCampaignDetail(2)).thenThrow(new DomainException(BusinessErrorCode.ACTIVITY_CANCELED));
        mvc.perform(get("/api/v1/campaigns/1")).andExpect(status().isNotFound());
        mvc.perform(get("/api/v1/campaigns/2")).andExpect(status().isGone());
    }
}
