package com.xfwang1993.seckill.infrastructure.order;

import com.xfwang1993.seckill.application.campaign.QueryCampaignInventoryUseCase;
import com.xfwang1993.seckill.application.order.HandlePaymentNotificationUseCase;
import com.xfwang1993.seckill.domain.order.CancelReason;
import com.xfwang1993.seckill.domain.order.ChannelDeductStatus;
import com.xfwang1993.seckill.domain.order.OrderStatus;
import com.xfwang1993.seckill.domain.order.RefundStatus;
import com.xfwang1993.seckill.domain.order.SeckillOrder;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;
import com.xfwang1993.seckill.infrastructure.MiddlewareFixtureIT;
import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

public class PaymentAndChannelDeductIT extends MiddlewareFixtureIT {
    @Test
    public void replayCommitsOneTransitionAndOneExternalDeduction() throws Exception {
        long id = campaign(1);
        var order = place(id, "buyer");
        concurrent(10, i -> paid(order));
        for (int i = 0; i < 5; i++) paid(order);
        assertEquals(1, deductions.size());
        assertEquals(0, inventory.getDeductCallCount());
        inventory.setDeductUnavailable(true);
        assertFalse(deduct.executeForOrder(order.orderId()));
        clock.advance(Duration.ofMinutes(5));
        inventory.setDeductUnavailable(false);
        assertTrue(deduct.executeForOrder(order.orderId()));
        assertTrue(deduct.executeForOrder(order.orderId()));
        assertEquals(1, inventory.ledgerSnapshot().size());
        assertEquals(1, campaigns.findSku(id, SKU).orElseThrow().externalDeductedStock());
    }

    @Test
    public void payVersusCancel() throws Exception {
        long id = campaign(100);
        for (int i = 0; i < RACE_ROUNDS; i++) {
            var order = place(id, "race-" + i);
            concurrent(2, side -> {
                if (side == 0) paid(order);
                else {
                    try { cancel.cancelByUser(order.userId(), order.orderId()); }
                    catch (DomainException ex) { assertEquals(BusinessErrorCode.INVALID_STATE, ex.errorCode()); }
                }
            });
            assertLegalRace(order);
        }
        var sku = campaigns.findSku(id, SKU).orElseThrow();
        assertEquals(100, sku.remainingStock() + sku.soldStock());
        assertEquals(sku.soldStock(), deductions.size());
    }

    private void assertLegalRace(SeckillOrder original) {
        var result = orders.findById(original.orderId()).orElseThrow();
        if (result.status() == OrderStatus.CANCELED) {
            assertEquals(RefundStatus.REFUNDED, result.refundStatus());
            assertEquals(1, refunds.findByOrderId(result.orderId()).size());
        } else {
            assertEquals(OrderStatus.PAID, result.status());
            assertTrue(refunds.findByOrderId(result.orderId()).isEmpty());
        }
    }

    @Test
    void failedCallbackAndLatePaymentAfterCancellationRetryRefund() {
        long id = campaign(1);
        var order = place(id, "buyer");
        var failure = new HandlePaymentNotificationUseCase.Command(order.paymentId(), order.orderId(),
                HandlePaymentNotificationUseCase.EventType.FAILED, null, clock.instant());
        callback.execute(failure);
        callback.execute(failure);
        assertEquals(CancelReason.PAYMENT_FAILED, orders.findById(order.orderId()).orElseThrow().cancelReason());
        payment.setRefundUnavailable(true);
        paid(order);
        assertEquals(RefundStatus.REFUNDING, orders.findById(order.orderId()).orElseThrow().refundStatus());
        payment.setRefundUnavailable(false);
        clock.advance(Duration.ofSeconds(30));
        refund.retryDueRefunds(10);
        paid(order);
        assertLegalRace(order);
        assertEquals(0, inventory.getDeductCallCount());
        assertTrue(deductions.isEmpty());
        var missing = new HandlePaymentNotificationUseCase.Command("missing", 1,
                HandlePaymentNotificationUseCase.EventType.FAILED, null, clock.instant());
        assertEquals(BusinessErrorCode.ORDER_NOT_FOUND, assertThrows(DomainException.class, () -> callback.execute(missing)).errorCode());
    }

    @Test
    void ac27_tenStockThreeCancelModesThreeRebuysFiveNormalTwoOutagePaidDrivenByCompensator() {
        long id = campaign(10);
        // Wire real asynchronous channel-deduct consumer handler for AC-27 end-to-end flow (T112).
        events.setChannelDeductHandler(deduct::executeForOrder);

        List<SeckillOrder> created = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            created.add(place(id, "ac27-buyer-" + i));
        }
        assertEquals(0, inventory.getDeductCallCount());
        assertEquals(new QueryCampaignInventoryUseCase.InventorySnapshotView(10, 0, 10, 0),
                queryInventory.execute(id, SKU).summary());

        // Cancel 2 orders (USER_CANCEL + PAYMENT_FAILED), pay 5 normal orders, pay 2 outage orders, let 1 time out.
        cancel.cancelByUser(created.get(0).userId(), created.get(0).orderId());
        callback.execute(new HandlePaymentNotificationUseCase.Command(
                created.get(1).paymentId(), created.get(1).orderId(),
                HandlePaymentNotificationUseCase.EventType.FAILED, null, clock.instant()));

        for (int i = 3; i <= 7; i++) {
            paid(created.get(i));
        }
        assertEquals(5, inventory.ledgerSnapshot().size());

        inventory.setDeductUnavailable(true);
        for (int i = 8; i <= 9; i++) {
            paid(created.get(i));
            assertEquals(ChannelDeductStatus.PENDING, orders.findById(created.get(i).orderId()).orElseThrow().channelDeductStatus());
        }
        assertEquals(5, inventory.ledgerSnapshot().size());

        // Expire remaining unpaid order[2] via real VerifyTimeoutOrdersUseCase -> 3rd cancel mode (TIMEOUT).
        clock.advance(Duration.ofMinutes(16));
        assertEquals(1, timeout.execute().canceledTimeout());
        assertEquals(new QueryCampaignInventoryUseCase.InventorySnapshotView(10, 7, 0, 3),
                queryInventory.execute(id, SKU).summary());

        // 3 new buyers re-buy all 3 restored units.
        for (int r = 0; r < 3; r++) {
            assertEquals(OrderStatus.PENDING_PAYMENT, place(id, "ac27-rebuy-" + r).status());
        }
        assertEquals(new QueryCampaignInventoryUseCase.InventorySnapshotView(10, 7, 3, 0),
                queryInventory.execute(id, SKU).summary());

        // Recover external inventory & drive real CompensateOrderAsyncUseCase to drain the 2 outage deductions.
        inventory.setDeductUnavailable(false);
        clock.advance(Duration.ofSeconds(15));
        compensate.execute(true);
        assertEquals(7, inventory.ledgerSnapshot().size());
        assertEquals(7, campaigns.findSku(id, SKU).orElseThrow().externalDeductedStock());
    }
}
