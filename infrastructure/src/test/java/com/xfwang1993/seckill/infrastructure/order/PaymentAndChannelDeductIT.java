package com.xfwang1993.seckill.infrastructure.order;

import com.xfwang1993.seckill.application.order.HandlePaymentNotificationUseCase;
import com.xfwang1993.seckill.domain.order.CancelReason;
import com.xfwang1993.seckill.domain.order.OrderStatus;
import com.xfwang1993.seckill.domain.order.RefundStatus;
import com.xfwang1993.seckill.domain.order.SeckillOrder;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;
import com.xfwang1993.seckill.infrastructure.MiddlewareFixtureIT;
import org.junit.jupiter.api.Test;
import java.time.Duration;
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
}
