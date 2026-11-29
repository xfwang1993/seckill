package com.xfwang1993.seckill.application.campaign;

import com.xfwang1993.seckill.domain.campaign.CampaignRepository;
import com.xfwang1993.seckill.domain.campaign.CampaignSku;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static com.xfwang1993.seckill.application.support.Fixtures.*;
import static com.xfwang1993.seckill.domain.shared.BusinessErrorCode.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class QueryCampaignInventoryUseCaseTest {
    @Test void latestLedgerSnapshotReflectsPurchasePaymentAndCancelWithoutCaching() {
        var repo = mock(CampaignRepository.class);
        var query = new QueryCampaignInventoryUseCase(repo);
        var c = campaign(7, NOW, NOW.plusSeconds(100));
        var book = c.requireSku("book");
        var tea = CampaignSku.createNew(7, "tea", book.activityPrice(), 1);
        var twoPurchases = book.withDeductedOne().withDeductedOne();
        var paid = twoPurchases.withConfirmedPaidOne();
        when(repo.findById(7)).thenReturn(Optional.of(c));
        when(repo.findSkusByCampaignId(7)).thenReturn(List.of(book, tea), List.of(twoPurchases, tea),
                List.of(paid, tea), List.of(paid.withRestoredOne(), tea));
        assertEquals(new QueryCampaignInventoryUseCase.InventorySnapshotView(3, 0, 0, 3), query.execute(7, null).summary());
        assertEquals(new QueryCampaignInventoryUseCase.InventorySnapshotView(2, 0, 2, 0), query.execute(7, "book").summary());
        assertEquals(new QueryCampaignInventoryUseCase.InventorySnapshotView(3, 1, 1, 1), query.execute(7, null).summary());
        assertEquals(new QueryCampaignInventoryUseCase.InventorySnapshotView(3, 1, 0, 2), query.execute(7, null).summary());
        assertError(SKU_NOT_IN_ACTIVITY, () -> query.execute(7, "unknown"));
    }
}
