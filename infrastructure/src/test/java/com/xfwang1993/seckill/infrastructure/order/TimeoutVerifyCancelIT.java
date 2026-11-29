package com.xfwang1993.seckill.infrastructure.order;

import com.xfwang1993.seckill.domain.order.CancelReason;
import com.xfwang1993.seckill.domain.order.OrderStatus;
import com.xfwang1993.seckill.domain.order.RefundStatus;
import com.xfwang1993.seckill.infrastructure.MiddlewareFixtureIT;
import org.junit.jupiter.api.Test;
import java.math.BigDecimal;
import java.time.Duration;
import static org.junit.jupiter.api.Assertions.*;

public class TimeoutVerifyCancelIT extends MiddlewareFixtureIT {
    @Test
    public void repeatedTimeoutsRestoreExactlyOnce() throws Exception {
        long id = campaign(3);
        var unpaid = place(id, "unpaid");
        var remotePaid = place(id, "paid");
        var late = place(id, "late");
        payment.markRemotePaid(remotePaid.paymentId(), remotePaid.orderId(), clock.instant(), BigDecimal.TEN);
        clock.advance(Duration.ofHours(2));
        payment.setQueryUnavailable(true);
        assertEquals(3, timeout.execute().deferredOnError());
        paid(late);
        payment.setQueryUnavailable(false);
        concurrent(2, i -> timeout.execute());
        assertEquals(OrderStatus.PAID, orders.findById(remotePaid.orderId()).orElseThrow().status());
        assertEquals(OrderStatus.PAID, orders.findById(late.orderId()).orElseThrow().status());
        assertEquals(CancelReason.TIMEOUT, orders.findById(unpaid.orderId()).orElseThrow().cancelReason());
        assertEquals(1, campaigns.findSku(id, SKU).orElseThrow().remainingStock());
        assertEquals(1, quota.getCurrentStock(id, SKU).orElseThrow());
        assertEquals(0, timeout.execute().scanned());
        assertTrue(purchase(id, "after-end").ticketId().startsWith("F1."));
        assertEquals(0, inventory.getDeductCallCount());
    }

    @Test
    public void laterPagesAreProcessedEvenWhenTheOldestOrdersCannotBeVerified() {
        long id = campaign(5);
        var first = place(id, "first");
        var second = place(id, "second");
        place(id, "third");
        place(id, "fourth");
        place(id, "fifth");
        // Both oldest gateway references are unavailable, and all five rows share the same expiry.
        jdbc.update("UPDATE seckill_order SET payment_id = CONCAT('unknown-', order_id) WHERE order_id IN (?, ?)",
                first.orderId(), second.orderId());
        clock.advance(Duration.ofMinutes(15));
        var sweep = timeout.execute(2);
        assertEquals(5, sweep.scanned());
        assertEquals(2, sweep.deferredOnError());
        assertEquals(3, sweep.canceledTimeout());
        assertEquals(2, timeout.execute(1).scanned());
        assertEquals(3, campaigns.findSku(id, SKU).orElseThrow().remainingStock());
    }

    @Test
    public void recoversCommittedRemoteCreationAndPreservesItsRemainingPaymentWindow() {
        long id = campaign(1);
        payment.setCreateUnavailable(true);
        var order = place(id, "interrupted");
        assertTrue(orders.findById(order.orderId()).orElseThrow().paymentRpcAmbiguous());
        clock.advance(Duration.ofMinutes(10));
        payment.setCreateUnavailable(false);
        assertTrue(orders.markPaymentRpcAmbiguous(order.orderId(), clock.instant()));
        var accepted = payment.createPayment(order.orderId(), order.userId(), SKU, 1);
        // Crash before the local write, then restart at the fallback deadline.
        clock.advance(Duration.ofMinutes(5));
        var original = orders.findById(order.orderId()).orElseThrow();
        assertFalse(orders.markPaymentRpcAmbiguous(order.orderId(), clock.instant()));
        assertEquals(0, timeout.execute().canceledTimeout());
        var repaired = orders.findById(order.orderId()).orElseThrow();
        assertEquals(accepted.paymentId(), repaired.paymentId());
        assertEquals(accepted.createdAt().plus(Duration.ofMinutes(15)), repaired.payExpireTime());
        assertFalse(cancel.cancelVerifiedTimeout(original));
        clock.advance(Duration.ofMinutes(10));
        assertFalse(cancel.cancelVerifiedTimeout(original));
        assertEquals(1, timeout.execute().canceledTimeout());
        assertEquals(1, campaigns.findSku(id, SKU).orElseThrow().remainingStock());
    }

    @Test
    public void callbackVersusTimeout() throws Exception {
        for (int i = 0; i < RACE_ROUNDS; i++) {
            long id = campaign(1);
            var order = place(id, "race-" + i);
            clock.advance(Duration.ofMinutes(16));
            concurrent(2, side -> {
                if (side == 0) paid(order);
                else timeout.execute();
            });
            var current = orders.findById(order.orderId()).orElseThrow();
            var sku = campaigns.findSku(id, SKU).orElseThrow();
            if (current.status() == OrderStatus.CANCELED) {
                assertEquals(CancelReason.TIMEOUT, current.cancelReason());
                assertEquals(RefundStatus.REFUNDED, current.refundStatus());
                assertEquals(1, sku.remainingStock());
            } else {
                assertEquals(OrderStatus.PAID, current.status());
                assertEquals(1, sku.soldStock());
                assertTrue(refunds.findByOrderId(current.orderId()).isEmpty());
            }
        }
    }
}
