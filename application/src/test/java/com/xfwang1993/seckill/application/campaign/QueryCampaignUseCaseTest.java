package com.xfwang1993.seckill.application.campaign;

import com.xfwang1993.seckill.application.port.CampaignCachePort;
import com.xfwang1993.seckill.application.port.InventorySystemPort;
import com.xfwang1993.seckill.application.port.QuotaReservationPort;
import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.campaign.CampaignRepository;
import com.xfwang1993.seckill.domain.campaign.CampaignStatus;
import com.xfwang1993.seckill.domain.campaign.StockIndicator;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.function.Supplier;

import static com.xfwang1993.seckill.application.support.Fixtures.*;
import static com.xfwang1993.seckill.domain.shared.BusinessErrorCode.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class QueryCampaignUseCaseTest {
    final CampaignRepository campaigns = mock(CampaignRepository.class);
    final CampaignCachePort cache = mock(CampaignCachePort.class);
    final QuotaReservationPort quota = mock(QuotaReservationPort.class);
    final QueryCampaignUseCase query = new QueryCampaignUseCase(campaigns, cache, quota, mock(InventorySystemPort.class), CLOCK);
    final Campaign active = campaign(7, NOW, NOW.plusSeconds(600));

    @Test void activeListOmitsCanceledAndEnded() {
        Campaign ended = campaign(8, NOW.minusSeconds(400), NOW);
        Campaign future = campaign(9, NOW.plusSeconds(1000), NOW.plusSeconds(1500));
        when(campaigns.findVisibleForCend(NOW)).thenReturn(List.of(ended, future, active, future.cancel(NOW)));
        assertEquals(List.of(7L, 9L), query.listVisibleCampaigns().stream().map(QueryCampaignUseCase.CampaignSummaryView::campaignId).toList());
    }

    @Test void detailDistinguishesMissingCanceledAndEnded() {
        Campaign future = campaign(7, NOW.plusSeconds(1000), NOW.plusSeconds(1300));
        Campaign ended = campaign(7, NOW.minusSeconds(900), NOW);
        when(cache.getCampaignMetadata(eq(7L), eq(NOW), any())).thenReturn(
                Optional.empty(), Optional.of(future.cancel(NOW)), Optional.of(ended));
        assertError(ACTIVITY_NOT_FOUND, () -> query.getCampaignDetail(7));
        assertError(ACTIVITY_CANCELED, () -> query.getCampaignDetail(7));
        assertEquals(CampaignStatus.ENDED, query.getCampaignDetail(7).status());
    }

    @Test void unavailableCatalogDegradesOnlyDisplayAndStockLoaderReflectsRestoration() {
        when(cache.getCampaignMetadata(eq(7L), eq(NOW), any())).thenReturn(Optional.of(active));
        when(cache.getSkuDisplayInfo(any(), any())).thenThrow(new IllegalStateException("catalog offline"));
        when(cache.getStockIndicator(eq(7L), eq("book"), any())).thenAnswer(
                call -> call.<Supplier<StockIndicator>>getArgument(2).get());
        when(quota.getCurrentStock(7, "book")).thenReturn(OptionalInt.of(0), OptionalInt.of(1));
        var sku = query.getCampaignDetail(7).skus().getFirst();
        assertTrue(sku.skuInfoDegraded());
        assertEquals("book", sku.skuName());
        assertNull(sku.imageUrl());
        assertEquals(StockIndicator.SOLD_OUT, sku.stockStatus());
        assertEquals(StockIndicator.IN_STOCK, query.getCampaignDetail(7).skus().getFirst().stockStatus());
    }
}
