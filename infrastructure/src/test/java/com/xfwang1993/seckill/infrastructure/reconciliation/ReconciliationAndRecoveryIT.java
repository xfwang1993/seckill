package com.xfwang1993.seckill.infrastructure.reconciliation;

import com.xfwang1993.seckill.application.purchase.RecoverStaleReservationUseCase;
import com.xfwang1993.seckill.application.reconciliation.ReconcileExternalInventoryUseCase;
import com.xfwang1993.seckill.application.reconciliation.ReconcileInternalInventoryUseCase;
import com.xfwang1993.seckill.application.reconciliation.ReconcilePaymentUseCase;
import com.xfwang1993.seckill.domain.order.ChannelDeductStatus;
import com.xfwang1993.seckill.domain.order.OrderStatus;
import com.xfwang1993.seckill.domain.purchase.TicketStatus;
import com.xfwang1993.seckill.domain.reconciliation.DiffType;
import com.xfwang1993.seckill.domain.reconciliation.ReconciliationDiff;
import com.xfwang1993.seckill.domain.shared.BusinessKey;
import com.xfwang1993.seckill.infrastructure.MiddlewareFixtureIT;
import org.junit.jupiter.api.Test;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.Set;
import java.util.stream.Collectors;
import static org.junit.jupiter.api.Assertions.*;

public class ReconciliationAndRecoveryIT extends MiddlewareFixtureIT {
    @Test
    void aStorageFailureIsAttributedOnlyToTheAffectedActivityAndSku() {
        long a = campaign(1);
        long b = campaign(1);
        long unaffected = campaign(1);
        metrics.recordLocalFaultRejection(a, SKU, clock.instant());
        metrics.recordLocalFaultRejection(b, SKU, clock.instant());
        metrics.flushFaults();
        clock.advance(Duration.ofHours(2));
        var check = new ReconcileInternalInventoryUseCase(campaigns, orders, refunds, audits, quota, diffs, metrics, ids, clock);
        check.reconcileAll("final");
        check.reconcileAll("daily");
        var attributed = diffs.findAll().stream().filter(d -> d.diffType() == DiffType.LOCAL_FAULT_UNDERSELL)
                .map(ReconciliationDiff::campaignId).toList();
        assertEquals(2, attributed.size());
        assertEquals(Set.of(a, b), Set.copyOf(attributed));
        assertFalse(attributed.contains(unaffected));
    }

    @Test
    void staleReconciliationCannotUndoANewerStockReservation() {
        long id = campaign(5);
        quota.reserveStock(id, SKU, 10, "buyer", clock.instant());
        assertFalse(quota.reconcileStock(id, SKU, 5, 0, 4));
        assertEquals(4, quota.getCurrentStock(id, SKU).orElseThrow());
        assertTrue(quota.reconcileStock(id, SKU, 4, 1, 3));
        assertEquals(2, quota.getCurrentStock(id, SKU).orElseThrow());
        assertFalse(quota.reconcileStock(id, SKU, 2, 1, 5));
    }

    @Test
    void lostDeliveryIsRecoveredBeforeOrAfterActivityEnd() {
        long id = campaign(2);
        var recovery = new RecoverStaleReservationUseCase(quota, orders, campaigns, audits, tickets, limiter,
                messages::add, tx, metrics, ids, clock);
        long first = Long.parseLong(purchase(id, "buyer").ticketId());
        messages.clear(); // Process stopped between reservation and successful message consumption.
        clock.advance(Duration.ofSeconds(6));
        assertEquals(1, recovery.execute());
        assertEquals(first, create.execute(messages.remove()).orElseThrow().ticketId());
        long second = Long.parseLong(purchase(id, "late").ticketId());
        messages.clear();
        clock.advance(Duration.ofHours(2));
        assertEquals(1, recovery.execute());
        assertEquals(TicketStatus.FAILED, tickets.find(second).orElseThrow().status());
        assertEquals(0, recovery.execute());
        assertEquals(1, quota.getCurrentStock(id, SKU).orElseThrow());
    }

    @Test
    void sparseRowsRecoverLostMessagesEvenWhileBrokerIsOffline() {
        long id = campaign(1);
        payment.setCreateUnavailable(true);
        var order = place(id, "buyer");
        assertNull(order.paymentId());
        events.setMqUnavailable(true);
        payment.setCreateUnavailable(false);
        clock.advance(Duration.ofSeconds(16));
        compensate.execute(true);
        var withPayment = orders.findById(order.orderId()).orElseThrow();
        assertNotNull(withPayment.paymentId());
        paid(withPayment);
        clock.advance(Duration.ofSeconds(16));
        compensate.execute(true);
        assertEquals(ChannelDeductStatus.SUCCEEDED, orders.findById(order.orderId()).orElseThrow().channelDeductStatus());
        assertEquals(1, inventory.ledgerSnapshot().size());
    }

    @Test
    void threeLedgersRepairRecoverableDifferencesAndDeduplicateAlerts() {
        long id = campaign(5);
        var missingPaid = place(id, "missing");
        payment.markRemotePaid(missingPaid.paymentId(), missingPaid.orderId(), clock.instant(), BigDecimal.TEN);
        var canceled = place(id, "canceled");
        cancel.cancelByUser(canceled.userId(), canceled.orderId());
        payment.markRemotePaid(canceled.paymentId(), canceled.orderId(), clock.instant(), BigDecimal.TEN);
        payment.setRefundUnavailable(true);
        var localOnly = place(id, "local-only");
        paid(localOnly);
        var differentAmount = place(id, "amount");
        paid(differentAmount);
        payment.markRemotePaid(differentAmount.paymentId(), differentAmount.orderId(), clock.instant(), BigDecimal.ONE);
        payment.markRemotePaid("second-payment", differentAmount.orderId(), clock.instant(), BigDecimal.TEN);
        var paymentCheck = new ReconcilePaymentUseCase(orders, refunds, payment, getPayment, callback, refund,
                diffs, metrics, ids, clock);
        paymentCheck.reconcileBidirectional("final", id, clock.instant().minusSeconds(1), clock.instant());
        assertEquals(OrderStatus.PAID, orders.findById(missingPaid.orderId()).orElseThrow().status());
        clock.advance(Duration.ofSeconds(75));
        paymentCheck.reconcileIncremental("incremental");

        var campaign = campaigns.findById(id).orElseThrow();
        inventory.deductChannelInventory(1001L, id, SKU, 1, clock.instant());
        var external = new ReconcileExternalInventoryUseCase(campaigns, orders, inventory, deduct, diffs, metrics, ids, clock);
        external.reconcileCampaignLedger(campaign, "external", campaign.startTime(), clock.instant());
        redis.opsForValue().set(BusinessKey.stockRedisKey(id, SKU), "10");
        var internal = new ReconcileInternalInventoryUseCase(campaigns, orders, refunds, audits, quota, diffs, metrics, ids, clock);
        internal.reconcileAll("internal");
        assertEquals(campaigns.findSku(id, SKU).orElseThrow().remainingStock(), quota.getCurrentStock(id, SKU).orElseThrow());
        Set<DiffType> types = diffs.findAll().stream().map(ReconciliationDiff::diffType).collect(Collectors.toSet());
        assertTrue(types.containsAll(Set.of(DiffType.P1_MISSING_PAID_NOTIFY, DiffType.P2_CANCELED_PAID_NO_REFUND,
                DiffType.P3_PAID_LOCAL_UNPAID_REMOTE, DiffType.P4_DUPLICATE_PAYMENT, DiffType.P5_REFUND_STUCK_OR_FAILED,
                DiffType.P7_AMOUNT_AUDIT_DIFF, DiffType.I1_MISSING_EXTERNAL_DEDUCT, DiffType.I2_EXTERNAL_OVER_OR_DUP_DEDUCT,
                DiffType.INTERNAL_STOCK_DRIFT)), types::toString);
        int rows = diffs.findAll().size();
        internal.reconcileAll("replay");
        external.reconcileCampaignLedger(campaigns.findById(id).orElseThrow(), "replay", campaign.startTime(), clock.instant());
        assertEquals(rows, diffs.findAll().size());
    }
}
