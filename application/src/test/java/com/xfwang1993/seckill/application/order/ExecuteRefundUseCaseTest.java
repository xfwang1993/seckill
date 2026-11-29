package com.xfwang1993.seckill.application.order;

import com.xfwang1993.seckill.application.port.*;
import com.xfwang1993.seckill.application.support.Fixtures.Transactions;
import com.xfwang1993.seckill.domain.audit.AuditEventRepository;
import com.xfwang1993.seckill.domain.order.*;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static com.xfwang1993.seckill.application.support.Fixtures.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class ExecuteRefundUseCaseTest {
    @Test void duplicateCallbackAndOverlappingWorkerCannotRepeatOutstandingRefund() {
        RefundRecordRepository refunds = mock(RefundRecordRepository.class);
        PaymentGatewayPort gateway = mock(PaymentGatewayPort.class);
        var refund = new ExecuteRefundUseCase(refunds, mock(SeckillOrderRepository.class), mock(AuditEventRepository.class),
                gateway, mock(OrderAsyncEventPort.class), new Transactions(), mock(PurchaseMetricsPort.class), () -> 11, CLOCK);
        var reason = RefundReason.LATE_PAYMENT_AFTER_CANCEL;
        var queued = RefundRecord.createInitial(11, 33, "pay", reason, NOW);
        when(refunds.insertIfAbsent(queued)).thenReturn(true, false);
        when(refunds.claimDue("pay", NOW, NOW.plusSeconds(30))).thenReturn(true, false);
        when(refunds.findByPaymentId("pay")).thenReturn(Optional.of(queued));
        when(gateway.refund("pay", 33, reason.name())).thenReturn(
                new PaymentGatewayPort.RefundGatewayResult("pay", null, PaymentGatewayPort.RemoteRefundStatus.PROCESSING, null));

        assertEquals(1, refund.initiateAndExecute(33, "pay", reason).retryCount());
        assertEquals(RefundStatus.REFUNDING, refund.initiateAndExecute(33, "pay", reason).status());
        assertEquals(RefundStatus.REFUNDING, refund.invokeRefundGateway(queued).status());
        verify(gateway).refund("pay", 33, reason.name());
    }
}
