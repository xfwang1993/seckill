package com.xfwang1993.seckill.application.order;

import com.xfwang1993.seckill.application.port.OrderAsyncEventPort;
import com.xfwang1993.seckill.application.port.PaymentGatewayPort;
import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.application.support.Fixtures.Transactions;
import com.xfwang1993.seckill.domain.audit.AuditEventRepository;
import com.xfwang1993.seckill.domain.order.RefundReason;
import com.xfwang1993.seckill.domain.order.RefundRecord;
import com.xfwang1993.seckill.domain.order.RefundRecordRepository;
import com.xfwang1993.seckill.domain.order.RefundStatus;
import com.xfwang1993.seckill.domain.order.SeckillOrderRepository;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

import static com.xfwang1993.seckill.application.support.Fixtures.CLOCK;
import static com.xfwang1993.seckill.application.support.Fixtures.NOW;
import static com.xfwang1993.seckill.application.support.Fixtures.pending;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ExecuteRefundUseCaseTest {

    @Test
    void duplicateCallbackAndOverlappingWorkerCannotRepeatOutstandingRefund() {
        RefundRecordRepository refunds = mock(RefundRecordRepository.class);
        PaymentGatewayPort gateway = mock(PaymentGatewayPort.class);
        var refund = new ExecuteRefundUseCase(refunds, mock(SeckillOrderRepository.class), mock(AuditEventRepository.class),
                gateway, mock(OrderAsyncEventPort.class), new Transactions(), mock(PurchaseMetricsPort.class), () -> 11, CLOCK);
        var reason = RefundReason.LATE_PAYMENT_AFTER_CANCEL;
        var queued = RefundRecord.createInitial(11, 33, "pay", reason, NOW);
        var claimed = queued.withLease(NOW.plusSeconds(30), 1L);
        var stored = new AtomicReference<>(queued);

        when(refunds.insertIfAbsent(queued)).thenReturn(true, false);
        when(refunds.claimDue("pay", NOW, NOW.plusSeconds(30))).thenAnswer(inv -> {
            if (stored.get().leaseVersion() == 0L) {
                stored.set(claimed);
                return true;
            }
            return false;
        });
        when(refunds.findByPaymentId("pay")).thenAnswer(inv -> Optional.of(stored.get()));
        when(refunds.casUpdateClaimed(any(), eq(1L))).thenAnswer(inv -> {
            RefundRecord next = inv.getArgument(0);
            stored.set(next);
            return true;
        });
        when(gateway.refund("pay", 33, reason.name())).thenReturn(
                new PaymentGatewayPort.RefundGatewayResult("pay", null, PaymentGatewayPort.RemoteRefundStatus.PROCESSING, null));

        assertEquals(1, refund.initiateAndExecute(33, "pay", reason).retryCount());
        assertEquals(RefundStatus.REFUNDING, refund.initiateAndExecute(33, "pay", reason).status());
        assertEquals(RefundStatus.REFUNDING, refund.invokeRefundGateway(queued).status());
        verify(gateway).refund("pay", 33, reason.name());
    }

    @Test
    void postCommitAuditOrMetricsFailureNeverRevertsTerminalRefundToRetry() {
        RefundRecordRepository refunds = mock(RefundRecordRepository.class);
        SeckillOrderRepository orders = mock(SeckillOrderRepository.class);
        AuditEventRepository audits = mock(AuditEventRepository.class);
        OrderAsyncEventPort mq = mock(OrderAsyncEventPort.class);
        PaymentGatewayPort gateway = mock(PaymentGatewayPort.class);
        PurchaseMetricsPort metrics = mock(PurchaseMetricsPort.class);

        var useCase = new ExecuteRefundUseCase(refunds, orders, audits, gateway, mq, new Transactions(), metrics, () -> 12, CLOCK);
        var initial = RefundRecord.createInitial(12, 33, "pay-ok", RefundReason.LATE_PAYMENT_AFTER_CANCEL, NOW);
        var claimed = initial.withLease(NOW.plusSeconds(30), 1L);
        var stored = new AtomicReference<>(initial);

        when(refunds.claimDue("pay-ok", NOW, NOW.plusSeconds(30))).thenAnswer(inv -> {
            stored.set(claimed);
            return true;
        });
        when(refunds.findByPaymentId("pay-ok")).thenAnswer(inv -> Optional.of(stored.get()));
        when(refunds.casUpdateClaimed(any(), eq(1L))).thenAnswer(inv -> {
            RefundRecord next = inv.getArgument(0);
            stored.set(next);
            return true;
        });
        when(orders.findById(33)).thenReturn(Optional.of(pending()));
        doThrow(new RuntimeException("mq-down")).when(mq).publishAuditEvent(any());
        doThrow(new RuntimeException("audit-db-down")).when(audits).saveIgnore(any());
        when(gateway.refund("pay-ok", 33, RefundReason.LATE_PAYMENT_AFTER_CANCEL.name())).thenReturn(
                new PaymentGatewayPort.RefundGatewayResult("pay-ok", "ext-1", PaymentGatewayPort.RemoteRefundStatus.REFUNDED, null));

        RefundRecord result = useCase.invokeRefundGateway(initial);
        assertEquals(RefundStatus.REFUNDED, result.status());
        assertNull(result.failReason());
        assertEquals(RefundStatus.REFUNDED, stored.get().status());
        verify(refunds, times(1)).casUpdateClaimed(any(), eq(1L));
        verify(orders).updateRefundStatus(33, RefundStatus.REFUNDED, NOW);
    }

    @Test
    void staleLeaseWorkerCannotOverwriteTerminalRefund() {
        RefundRecordRepository refunds = mock(RefundRecordRepository.class);
        SeckillOrderRepository orders = mock(SeckillOrderRepository.class);
        PaymentGatewayPort gateway = mock(PaymentGatewayPort.class);

        var useCase = new ExecuteRefundUseCase(refunds, orders, mock(AuditEventRepository.class),
                gateway, mock(OrderAsyncEventPort.class), new Transactions(), mock(PurchaseMetricsPort.class), () -> 13, CLOCK);
        var initial = RefundRecord.createInitial(13, 33, "pay-race", RefundReason.DUPLICATE_PAYMENT, NOW);
        var claimedV1 = initial.withLease(NOW.plusSeconds(30), 1L);
        var terminalByNewerWorker = claimedV1.withLease(NOW.plusSeconds(60), 2L).markRefunded("ext-new", NOW.plusSeconds(35));

        when(refunds.claimDue("pay-race", NOW, NOW.plusSeconds(30))).thenReturn(true);
        // First read returns v1 lease; after slow RPC, row is already REFUNDED at v3 so casUpdateClaimed(v1) returns false.
        when(refunds.findByPaymentId("pay-race")).thenReturn(Optional.of(claimedV1), Optional.of(terminalByNewerWorker));
        when(gateway.refund("pay-race", 33, RefundReason.DUPLICATE_PAYMENT.name())).thenReturn(
                new PaymentGatewayPort.RefundGatewayResult("pay-race", null, PaymentGatewayPort.RemoteRefundStatus.REFUND_FAILED, "stale-err"));
        when(refunds.casUpdateClaimed(any(), eq(1L))).thenReturn(false);

        RefundRecord result = useCase.invokeRefundGateway(initial);
        assertEquals(RefundStatus.REFUNDED, result.status());
        assertEquals("ext-new", result.externalRefundId());
        verify(orders, times(0)).updateRefundStatus(anyLong(), any(), any());
    }

    @Test
    void retryDueRefundsIsolatesSingleRecordFailureAndAggregatesMultiRefundStatus() {
        RefundRecordRepository refunds = mock(RefundRecordRepository.class);
        SeckillOrderRepository orders = mock(SeckillOrderRepository.class);
        PaymentGatewayPort gateway = mock(PaymentGatewayPort.class);

        var useCase = new ExecuteRefundUseCase(refunds, orders, mock(AuditEventRepository.class),
                gateway, mock(OrderAsyncEventPort.class), new Transactions(), mock(PurchaseMetricsPort.class), () -> 14, CLOCK);

        RefundRecord bad = RefundRecord.createInitial(14, 33, "pay-bad", RefundReason.DUPLICATE_PAYMENT, NOW);
        RefundRecord good = RefundRecord.createInitial(15, 33, "pay-good", RefundReason.DUPLICATE_PAYMENT, NOW);
        RefundRecord goodClaimed = good.withLease(NOW.plusSeconds(30), 1L);
        RefundRecord existingFailed = RefundRecord.createInitial(16, 33, "pay-failed", RefundReason.DUPLICATE_PAYMENT, NOW)
                .markFailed("x".repeat(400), NOW);
        assertEquals(RefundRecord.MAX_FAIL_REASON_LENGTH, existingFailed.failReason().length());

        when(refunds.findRefundingDue(NOW, null, 0L, 10)).thenReturn(List.of(bad, good));
        when(refunds.claimDue("pay-bad", NOW, NOW.plusSeconds(30))).thenThrow(new RuntimeException("db-glitch-row-1"));
        when(refunds.claimDue("pay-good", NOW, NOW.plusSeconds(30))).thenReturn(true);
        when(refunds.findByPaymentId("pay-good")).thenReturn(Optional.of(goodClaimed));
        when(gateway.refund("pay-good", 33, RefundReason.DUPLICATE_PAYMENT.name())).thenReturn(
                new PaymentGatewayPort.RefundGatewayResult("pay-good", "ext-good", PaymentGatewayPort.RemoteRefundStatus.REFUNDED, null));
        when(refunds.casUpdateClaimed(any(), eq(1L))).thenReturn(true);
        when(refunds.findByOrderId(33)).thenReturn(List.of(existingFailed, goodClaimed));

        int processed = useCase.retryDueRefunds(10);
        assertEquals(1, processed);
        // Order has an existing REFUND_FAILED sibling, so aggregated status stays REFUND_FAILED (REFUND_FAILED > REFUNDING > REFUNDED).
        verify(orders).updateRefundStatus(33, RefundStatus.REFUND_FAILED, NOW);
    }
}
