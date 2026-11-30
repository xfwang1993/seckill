package com.xfwang1993.seckill.application.campaign;

import com.xfwang1993.seckill.application.port.CampaignCachePort;
import com.xfwang1993.seckill.application.port.InventorySystemPort;
import com.xfwang1993.seckill.application.port.QuotaReservationPort;
import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.campaign.CampaignRepository;
import com.xfwang1993.seckill.domain.campaign.CampaignStatus;
import com.xfwang1993.seckill.domain.campaign.StockIndicator;
import org.junit.jupiter.api.Test;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

import static com.xfwang1993.seckill.application.support.Fixtures.CLOCK;
import static com.xfwang1993.seckill.application.support.Fixtures.NOW;
import static com.xfwang1993.seckill.application.support.Fixtures.assertError;
import static com.xfwang1993.seckill.application.support.Fixtures.campaign;
import static com.xfwang1993.seckill.domain.shared.BusinessErrorCode.ACTIVITY_CANCELED;
import static com.xfwang1993.seckill.domain.shared.BusinessErrorCode.ACTIVITY_NOT_FOUND;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class QueryCampaignUseCaseTest {
    final CampaignRepository campaigns = mock(CampaignRepository.class);
    final CampaignCachePort cache = mock(CampaignCachePort.class);
    final QuotaReservationPort quota = mock(QuotaReservationPort.class);
    final QueryCampaignUseCase query = new QueryCampaignUseCase(campaigns, cache, quota, mock(InventorySystemPort.class), CLOCK);
    final Campaign active = campaign(7, NOW, NOW.plusSeconds(600));

    @Test
    void activeListOmitsCanceledAndEndedUsingSummaryProjectionWithoutLoadingSkus() {
        var ended = new CampaignRepository.CampaignSummary(8, "Ended", NOW.minusSeconds(400), NOW, false);
        var future = new CampaignRepository.CampaignSummary(9, "Future", NOW.plusSeconds(1000), NOW.plusSeconds(1500), false);
        var activeSummary = new CampaignRepository.CampaignSummary(7, "Active", NOW, NOW.plusSeconds(600), false);
        var canceled = new CampaignRepository.CampaignSummary(10, "Canceled", NOW.plusSeconds(1000), NOW.plusSeconds(1500), true);
        when(campaigns.findVisibleSummariesForCend(NOW)).thenReturn(List.of(ended, future, activeSummary, canceled));

        assertEquals(List.of(7L, 9L), query.listVisibleCampaigns().stream().map(QueryCampaignUseCase.CampaignSummaryView::campaignId).toList());
        verify(campaigns, never()).findSkusByCampaignId(any(Long.class));
        verify(campaigns, never()).findVisibleForCend(any());
    }

    @Test
    void detailDistinguishesMissingCanceledAndEnded() {
        Campaign future = campaign(7, NOW.plusSeconds(1000), NOW.plusSeconds(1300));
        Campaign ended = campaign(7, NOW.minusSeconds(900), NOW);
        when(cache.getCampaignMetadata(eq(7L), eq(NOW), any())).thenReturn(
                Optional.empty(), Optional.of(future.cancel(NOW)), Optional.of(ended));
        assertError(ACTIVITY_NOT_FOUND, () -> query.getCampaignDetail(7));
        assertError(ACTIVITY_CANCELED, () -> query.getCampaignDetail(7));
        assertEquals(CampaignStatus.ENDED, query.getCampaignDetail(7).status());
    }

    @Test
    void preLockNotStartedDetailUsesLoadedMetadataWithoutRedisOrExtraDbQueries() {
        Campaign future = campaign(7, NOW.plusSeconds(1000), NOW.plusSeconds(1600));
        when(cache.getCampaignMetadata(eq(7L), eq(NOW), any())).thenReturn(Optional.of(future));
        var detail = query.getCampaignDetail(7);
        assertEquals(CampaignStatus.NOT_STARTED, detail.status());
        assertEquals(StockIndicator.IN_STOCK, detail.skus().getFirst().stockStatus());
        verifyNoInteractions(quota);
        verify(campaigns, never()).findSku(eq(7L), any());
        verify(campaigns, never()).findSkusByCampaignId(7L);
    }

    @Test
    @SuppressWarnings("unchecked")
    void unavailableCatalogDegradesOnlyDisplayAndStockLoaderReflectsRestoration() {
        when(cache.getCampaignMetadata(eq(7L), eq(NOW), any())).thenReturn(Optional.of(active));
        when(cache.getSkuDisplayInfo(any(), any())).thenThrow(new IllegalStateException("catalog offline"));
        when(cache.getStockIndicators(eq(7L), eq(List.of("book")), any())).thenAnswer(
                call -> call.<Function<Collection<String>, Map<String, StockIndicator>>>getArgument(2).apply(List.of("book")));
        when(quota.getCurrentStocks(7, List.of("book"))).thenReturn(Map.of("book", 0), Map.of("book", 1));

        var sku = query.getCampaignDetail(7).skus().getFirst();
        assertTrue(sku.skuInfoDegraded());
        assertEquals("book", sku.skuName());
        assertNull(sku.imageUrl());
        assertEquals(StockIndicator.SOLD_OUT, sku.stockStatus());
        assertEquals(StockIndicator.IN_STOCK, query.getCampaignDetail(7).skus().getFirst().stockStatus());
    }
}
