package com.xfwang1993.seckill.application.campaign;

import com.xfwang1993.seckill.domain.campaign.CampaignRepository;
import com.xfwang1993.seckill.domain.campaign.CampaignSku;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static com.xfwang1993.seckill.application.support.Fixtures.NOW;
import static com.xfwang1993.seckill.application.support.Fixtures.assertError;
import static com.xfwang1993.seckill.application.support.Fixtures.campaign;
import static com.xfwang1993.seckill.domain.shared.BusinessErrorCode.ACTIVITY_NOT_FOUND;
import static com.xfwang1993.seckill.domain.shared.BusinessErrorCode.SKU_NOT_IN_ACTIVITY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class QueryCampaignInventoryUseCaseTest {

    @Test
    void latestLedgerSnapshotReflectsPurchasePaymentAndCancelWithoutDoubleScanningSkus() {
        var repo = mock(CampaignRepository.class);
        var query = new QueryCampaignInventoryUseCase(repo);
        var c = campaign(7, NOW, NOW.plusSeconds(100));
        var book = c.requireSku("book");
        var tea = CampaignSku.createNew(7, "tea", book.activityPrice(), 1);
        var twoPurchases = book.withDeductedOne().withDeductedOne();
        var paid = twoPurchases.withConfirmedPaidOne();

        when(repo.existsById(7)).thenReturn(true);
        when(repo.existsById(99)).thenReturn(false);
        when(repo.findSkusByCampaignId(7)).thenReturn(
                List.of(book, tea),
                List.of(paid, tea),
                List.of(paid.withRestoredOne(), tea));
        when(repo.findSku(7, "book")).thenReturn(Optional.of(twoPurchases));
        when(repo.findSku(7, "unknown")).thenReturn(Optional.empty());

        assertEquals(new QueryCampaignInventoryUseCase.InventorySnapshotView(3, 0, 0, 3), query.execute(7, null).summary());
        assertEquals(new QueryCampaignInventoryUseCase.InventorySnapshotView(2, 0, 2, 0), query.execute(7, "book").summary());
        assertEquals(new QueryCampaignInventoryUseCase.InventorySnapshotView(3, 1, 1, 1), query.execute(7, null).summary());
        assertEquals(new QueryCampaignInventoryUseCase.InventorySnapshotView(3, 1, 0, 2), query.execute(7, null).summary());
        assertError(SKU_NOT_IN_ACTIVITY, () -> query.execute(7, "unknown"));
        assertError(ACTIVITY_NOT_FOUND, () -> query.execute(99, null));

        // T120: Never calls findById (which loads all SKUs unnecessarily); SKU filter uses point lookup.
        verify(repo, never()).findById(7);
        verify(repo).findSku(7, "book");
    }
}
