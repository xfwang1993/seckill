package com.xfwang1993.seckill.application.purchase;

import com.xfwang1993.seckill.application.port.*;
import com.xfwang1993.seckill.application.support.Fixtures.Transactions;
import com.xfwang1993.seckill.domain.audit.*;
import com.xfwang1993.seckill.domain.campaign.*;
import com.xfwang1993.seckill.domain.order.*;
import com.xfwang1993.seckill.domain.purchase.*;
import com.xfwang1993.seckill.domain.shared.*;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

import static com.xfwang1993.seckill.application.support.Fixtures.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class RecoverStaleReservationUseCaseTest {

    final QuotaReservationPort quota = mock(QuotaReservationPort.class);
    final SeckillOrderRepository orders = mock(SeckillOrderRepository.class);
    final CampaignRepository campaigns = mock(CampaignRepository.class);
    final AuditEventRepository audits = mock(AuditEventRepository.class);
    final TicketCachePort tickets = mock(TicketCachePort.class);
    final UserRateLimitPort rate = mock(UserRateLimitPort.class);
    final PurchaseQueuePort queue = mock(PurchaseQueuePort.class);
    final Transactions tx = new Transactions();
    final PurchaseMetricsPort metrics = mock(PurchaseMetricsPort.class);
    final RecoverStaleReservationUseCase recovery = new RecoverStaleReservationUseCase(
            quota, orders, campaigns, audits, tickets, rate, queue, tx, metrics,
            new AtomicLong(500)::getAndIncrement, CLOCK);

    @Test
    void healsDuplicateTicketWithoutOverwritingWithFailedAfterCampaignEnds() {
        var resv = new QuotaReservationPort.StaleReservation(7L, "book", 88L, "buyer", NOW.minusSeconds(10));
        var original = pending().withPaymentCreated("pay-1", NOW.minusSeconds(5), NOW.minusSeconds(5));
        when(quota.findStaleReservations(any())).thenReturn(List.of(resv));
        when(orders.findByTicketId(88L)).thenReturn(Optional.empty());
        when(audits.findByBizRefAndType("88", AuditEventType.DUPLICATE_TICKET)).thenReturn(Optional.of(
                new AuditEvent(1L, 7L, "book", original.orderId(), "buyer", AuditEventType.DUPLICATE_TICKET,
                        0, "88", Long.toString(original.ticketId()), "ORDER_CREATE_CONSUMER", NOW.minusSeconds(8))));
        when(orders.findById(original.orderId())).thenReturn(Optional.of(original));

        assertEquals(1, recovery.execute());

        verify(audits, never()).saveIgnore(argThat(e -> e.eventType() == AuditEventType.POST_QUEUE_FAILED));
        verify(quota).rollbackReservation(7L, "book", 88L);
        verify(tickets).putTerminal(argThat(t -> t.ticketId().equals("88") && t.status() == TicketStatus.SUCCEEDED
                && original.orderId() == t.orderId()), any());
        verify(rate).rebindQueuedHold(new BusinessKey("buyer", 7L, "book"), 88L, original.ticketId());
    }

    @Test
    void healsPaidAndCanceledOrdersProperly() {
        var paidOrder = pending().withPaid("pay-1", NOW.minusSeconds(3), null, NOW.minusSeconds(3));
        var resvPaid = new QuotaReservationPort.StaleReservation(7L, "book", paidOrder.ticketId(), "buyer", NOW.minusSeconds(10));
        var camp = campaign(7L, NOW.minusSeconds(60), NOW.plusSeconds(3600));
        when(quota.findStaleReservations(any())).thenReturn(List.of(resvPaid));
        when(orders.findByTicketId(paidOrder.ticketId())).thenReturn(Optional.of(paidOrder));
        when(campaigns.findById(7L)).thenReturn(Optional.of(camp));

        assertEquals(1, recovery.execute());
        verify(rate).markPaid(new BusinessKey("buyer", 7L, "book"), paidOrder.ticketId(), paidOrder.orderId(),
                "pay-1", camp.endTime(), NOW);
        verify(quota).removeReservation(7L, "book", paidOrder.ticketId());
    }

    @Test
    void canceledCampaignMapsToActivityCanceledAndUsesPersistedOccurredAt() {
        var resv = new QuotaReservationPort.StaleReservation(7L, "book", 99L, "buyer", NOW.minusSeconds(20));
        var canceledCamp = campaign(7L, NOW.plusSeconds(600), NOW.plusSeconds(1200)).cancel(NOW.minusSeconds(30));
        when(quota.findStaleReservations(any())).thenReturn(List.of(resv));
        when(campaigns.findById(7L)).thenReturn(Optional.of(canceledCamp));
        when(audits.saveIgnore(any())).thenReturn(true);

        assertEquals(1, recovery.execute());

        verify(campaigns).lockSkuRow(7L, "book");
        verify(audits).saveIgnore(argThat(e -> e.eventType() == AuditEventType.POST_QUEUE_FAILED
                && BusinessErrorCode.ACTIVITY_CANCELED.name().equals(e.detail())
                && NOW.equals(e.occurredAt())));
        verify(tickets).putTerminal(argThat(t -> t.status() == TicketStatus.FAILED
                && t.failCode() == BusinessErrorCode.ACTIVITY_CANCELED
                && NOW.equals(t.createdAt()) && NOW.equals(t.finalizedAt())), any());
        verify(metrics).recordPurchaseFinalized(false);
    }

    @Test
    void abortedSubmissionRollsBackWithoutCachingFailedTicket() {
        var resv = new QuotaReservationPort.StaleReservation(7L, "book", 77L, "buyer", NOW.minusSeconds(10));
        when(quota.findStaleReservations(any())).thenReturn(List.of(resv));
        when(audits.findByBizRefAndType("77", AuditEventType.POST_QUEUE_FAILED)).thenReturn(Optional.of(
                new AuditEvent(2L, 7L, "book", 0L, "buyer", AuditEventType.POST_QUEUE_FAILED,
                        0, "77", BusinessErrorCode.SYSTEM_BUSY.name(), SubmitPurchaseUseCase.SUBMIT_ABORT_SOURCE,
                        Instant.parse("2026-11-29T02:59:55Z"))));

        assertEquals(1, recovery.execute());

        verify(quota).rollbackReservation(7L, "book", 77L);
        verify(rate).releaseQueuedHold(new BusinessKey("buyer", 7L, "book"), 77L);
        verify(tickets).delete(77L);
        verify(tickets, never()).putTerminal(any(), any());
        verify(metrics, never()).recordPurchaseFinalized(anyBoolean());
    }
}
