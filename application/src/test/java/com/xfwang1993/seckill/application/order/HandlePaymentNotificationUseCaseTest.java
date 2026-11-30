package com.xfwang1993.seckill.application.order;

import com.xfwang1993.seckill.application.port.OrderAsyncEventPort;
import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.application.port.TicketCachePort;
import com.xfwang1993.seckill.application.port.UserRateLimitPort;
import com.xfwang1993.seckill.application.support.Fixtures.Transactions;
import com.xfwang1993.seckill.domain.audit.AuditEventRepository;
import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.campaign.CampaignRepository;
import com.xfwang1993.seckill.domain.order.CancelReason;
import com.xfwang1993.seckill.domain.order.OrderStatus;
import com.xfwang1993.seckill.domain.order.RefundReason;
import com.xfwang1993.seckill.domain.order.SeckillOrder;
import com.xfwang1993.seckill.domain.order.SeckillOrderRepository;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;

import static com.xfwang1993.seckill.application.support.Fixtures.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * Unit tests covering all 6 BR-15 payment callback conflict/idempotency branches, especially
 * BR-15 ③ duplicate-different-paymentId refund preservation (T100, T132).
 */
class HandlePaymentNotificationUseCaseTest {

    private SeckillOrderRepository orders;
    private CampaignRepository campaigns;
    private AuditEventRepository audits;
    private CancelOrderUseCase cancelOrder;
    private ExecuteRefundUseCase executeRefund;
    private UserRateLimitPort rateLimit;
    private TicketCachePort tickets;
    private OrderAsyncEventPort mq;
    private PurchaseMetricsPort metrics;
    private HandlePaymentNotificationUseCase useCase;

    @BeforeEach
    void setUp() {
        orders = mock(SeckillOrderRepository.class);
        campaigns = mock(CampaignRepository.class);
        audits = mock(AuditEventRepository.class);
        cancelOrder = mock(CancelOrderUseCase.class);
        executeRefund = mock(ExecuteRefundUseCase.class);
        rateLimit = mock(UserRateLimitPort.class);
        tickets = mock(TicketCachePort.class);
        mq = mock(OrderAsyncEventPort.class);
        metrics = mock(PurchaseMetricsPort.class);
        useCase = new HandlePaymentNotificationUseCase(
                orders, campaigns, audits, cancelOrder, executeRefund,
                rateLimit, tickets, mq, new Transactions(), metrics, () -> 501L, CLOCK);
    }

    @Test
    void br15_3_duplicateDifferentPaymentIdOnPaidOrderTriggersDuplicateRefundWithoutExtraDeduction() {
        SeckillOrder alreadyPaid = pending().withPaid(
                "PAY-ORIG", NOW.minusSeconds(30), NOW.minusSeconds(35), new BigDecimal("9.90"), NOW.minusSeconds(30));
        when(orders.findById(alreadyPaid.orderId())).thenReturn(Optional.of(alreadyPaid));
        when(orders.casTransitionToPaid(anyLong(), anyString(), any(), any(), any(), any())).thenReturn(false);

        Instant dupEventTime = NOW.minusSeconds(5);
        BigDecimal dupPaidAmount = new BigDecimal("8.50");
        useCase.execute(new HandlePaymentNotificationUseCase.Command(
                "PAY-DUP-2", alreadyPaid.orderId(),
                HandlePaymentNotificationUseCase.EventType.PAID, dupPaidAmount, dupEventTime));

        // Must trigger DUPLICATE_PAYMENT refund strictly for PAY-DUP-2 preserving its own paidAmount & eventTime.
        verify(executeRefund).initiateAndExecute(
                alreadyPaid.orderId(), "PAY-DUP-2", RefundReason.DUPLICATE_PAYMENT, dupPaidAmount, dupEventTime);
        // Must NEVER deduct stock or publish channel deduct again.
        verify(campaigns, never()).confirmPaidStock(anyLong(), anyString());
        verify(mq, never()).publishChannelDeduct(anyLong(), anyLong(), anyString(), any(), any());
    }

    @Test
    void br15_samePaymentIdReplayIsIdempotentNoRefundNoExtraChannelDeduct() {
        SeckillOrder alreadyPaid = pending().withPaid(
                "PAY-ORIG", NOW.minusSeconds(30), NOW.minusSeconds(35), new BigDecimal("9.90"), NOW.minusSeconds(30));
        when(orders.findById(alreadyPaid.orderId())).thenReturn(Optional.of(alreadyPaid));
        when(orders.casTransitionToPaid(anyLong(), anyString(), any(), any(), any(), any())).thenReturn(false);

        useCase.execute(new HandlePaymentNotificationUseCase.Command(
                "PAY-ORIG", alreadyPaid.orderId(),
                HandlePaymentNotificationUseCase.EventType.PAID, new BigDecimal("9.90"), NOW));

        verifyNoInteractions(executeRefund);
        verify(mq, never()).publishChannelDeduct(anyLong(), anyLong(), anyString(), any(), any());
    }

    @Test
    void br15_4_latePaidCallbackOnCanceledOrderTriggersLatePaymentRefund() {
        SeckillOrder canceled = pending().withCanceled(CancelReason.TIMEOUT, NOW.minusSeconds(20));
        when(orders.findById(canceled.orderId())).thenReturn(Optional.of(canceled));
        when(orders.casTransitionToPaid(anyLong(), anyString(), any(), any(), any(), any())).thenReturn(false);

        Instant lateEventTime = NOW.minusSeconds(2);
        BigDecimal lateAmount = new BigDecimal("7.77");
        useCase.execute(new HandlePaymentNotificationUseCase.Command(
                "PAY-LATE", canceled.orderId(),
                HandlePaymentNotificationUseCase.EventType.PAID, lateAmount, lateEventTime));

        verify(executeRefund).initiateAndExecute(
                canceled.orderId(), "PAY-LATE", RefundReason.LATE_PAYMENT_AFTER_CANCEL, lateAmount, lateEventTime);
        verify(mq, never()).publishChannelDeduct(anyLong(), anyLong(), anyString(), any(), any());
    }

    @Test
    void pendingToPaidRecordsLocalPaidAtAndUpstreamEventTimeAndPublishesChannelDeduct() {
        SeckillOrder pending = pending();
        Campaign active = campaign(pending.campaignId(), NOW.minusSeconds(60), NOW.plusSeconds(600));
        when(orders.findById(pending.orderId())).thenReturn(Optional.of(pending));
        when(campaigns.findById(pending.campaignId())).thenReturn(Optional.of(active));
        when(orders.casTransitionToPaid(eq(pending.orderId()), eq("PAY-1"), eq(NOW), eq(NOW.minusSeconds(12)),
                eq(new BigDecimal("1.23")), eq(NOW))).thenReturn(true);
        when(campaigns.confirmPaidStock(pending.campaignId(), pending.skuId())).thenReturn(true);

        useCase.execute(new HandlePaymentNotificationUseCase.Command(
                "PAY-1", pending.orderId(),
                HandlePaymentNotificationUseCase.EventType.PAID, new BigDecimal("1.23"), NOW.minusSeconds(12)));

        verify(campaigns).confirmPaidStock(pending.campaignId(), pending.skuId());
        verify(mq).publishChannelDeduct(eq(pending.orderId()), eq(pending.campaignId()), eq(pending.skuId()), eq(NOW), any());
        verifyNoInteractions(executeRefund);
    }

    @Test
    void failedEventCancelsPendingOnlyAndMissingOrderRecordsCallbackRejected() {
        SeckillOrder pending = pending();
        when(orders.findById(pending.orderId())).thenReturn(Optional.of(pending));
        useCase.execute(new HandlePaymentNotificationUseCase.Command(
                "PAY-F", pending.orderId(), HandlePaymentNotificationUseCase.EventType.FAILED, null, NOW));
        verify(cancelOrder).executeCancelCas(pending.orderId(), CancelReason.PAYMENT_FAILED);

        when(orders.findById(999L)).thenReturn(Optional.empty());
        DomainException ex = assertThrows(DomainException.class, () -> useCase.execute(
                new HandlePaymentNotificationUseCase.Command(
                        "PAY-X", 999L, HandlePaymentNotificationUseCase.EventType.PAID, BigDecimal.TEN, NOW)));
        assertEquals(BusinessErrorCode.ORDER_NOT_FOUND, ex.errorCode());
        verify(metrics).recordCallbackRejected("order_not_found");
    }
}
