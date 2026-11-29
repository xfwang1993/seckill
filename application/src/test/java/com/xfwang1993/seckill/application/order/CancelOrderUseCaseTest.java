package com.xfwang1993.seckill.application.order;

import com.xfwang1993.seckill.application.port.*;
import com.xfwang1993.seckill.application.support.Fixtures.Transactions;
import com.xfwang1993.seckill.domain.audit.AuditEventRepository;
import com.xfwang1993.seckill.domain.campaign.CampaignRepository;
import com.xfwang1993.seckill.domain.order.*;
import com.xfwang1993.seckill.domain.shared.BusinessKey;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

import static com.xfwang1993.seckill.application.support.Fixtures.*;
import static com.xfwang1993.seckill.domain.shared.BusinessErrorCode.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class CancelOrderUseCaseTest {
    final SeckillOrderRepository orders = mock(SeckillOrderRepository.class);
    final CampaignRepository campaigns = mock(CampaignRepository.class);
    final UserRateLimitPort keys = mock(UserRateLimitPort.class);
    final QuotaReservationPort quota = mock(QuotaReservationPort.class);
    final Transactions tx = new Transactions();
    final CancelOrderUseCase cancel = new CancelOrderUseCase(orders, campaigns, mock(AuditEventRepository.class), quota,
            keys, mock(CampaignCachePort.class), mock(OrderAsyncEventPort.class), tx, () -> 11, CLOCK);

    @Test void userCancelReleasesOnlyThisTicketAndRestoresStockOnce() {
        var stored = new AtomicReference<>(pending());
        when(orders.findById(33)).thenAnswer(call -> Optional.of(stored.get()));
        when(orders.casTransitionToCanceled(33, CancelReason.USER_CANCEL, NOW, NOW)).thenAnswer(call -> {
            assertTrue(tx.active);
            stored.updateAndGet(o -> o.withCanceled(CancelReason.USER_CANCEL, NOW));
            return true;
        });
        when(campaigns.restoreOneStock(7, "book")).thenReturn(true);
        when(campaigns.findSku(7, "book")).thenReturn(campaign(7, NOW, NOW.plusSeconds(9)).findSku("book"));
        when(orders.markRedisSynced(33, NOW)).thenAnswer(call -> {
            stored.updateAndGet(o -> o.withRedisSynced(true, NOW));
            return true;
        });
        assertEquals(33, cancel.cancelByUser("buyer", 33).activeKey());
        assertError(INVALID_STATE, () -> cancel.cancelByUser("buyer", 33));
        assertTrue(cancel.syncCanceledOrderToRedis(33));
        verify(campaigns).restoreOneStock(7, "book");
        verify(quota).restoreCanceledStock(7, "book", 33, 2);
        verify(keys).deleteBusinessKey(new BusinessKey("buyer", 7, "book"), 44);
    }

    @Test void paidAndCrossUserRejectWithoutTouchingStock() {
        var paid = pending().withPaid("pay", NOW, BigDecimal.ONE, NOW);
        when(orders.findById(33)).thenReturn(Optional.of(paid));
        assertError(FORBIDDEN, () -> cancel.cancelByUser("other", 33));
        assertError(INVALID_STATE, () -> cancel.cancelByUser("buyer", 33));
        verifyNoInteractions(campaigns, quota, keys);
    }
}
