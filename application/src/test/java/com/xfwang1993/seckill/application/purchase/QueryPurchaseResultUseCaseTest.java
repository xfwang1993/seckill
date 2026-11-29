package com.xfwang1993.seckill.application.purchase;

import com.xfwang1993.seckill.application.port.TicketCachePort;
import com.xfwang1993.seckill.domain.audit.*;
import com.xfwang1993.seckill.domain.order.SeckillOrderRepository;
import com.xfwang1993.seckill.domain.purchase.*;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static com.xfwang1993.seckill.application.support.Fixtures.*;
import static com.xfwang1993.seckill.domain.shared.BusinessErrorCode.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class QueryPurchaseResultUseCaseTest {
    final SignedTicketCodec codec = new SignedTicketCodec("tests-only-secret-material");
    final TicketCachePort cache = mock(TicketCachePort.class);
    final SeckillOrderRepository orders = mock(SeckillOrderRepository.class);
    final AuditEventRepository audit = mock(AuditEventRepository.class);
    final QueryPurchaseResultUseCase query = new QueryPurchaseResultUseCase(codec, cache, orders, audit, CLOCK);

    @Test void historicalSignedFailureIsPermanentOwnerOnlyAndRequiresNoStorage() {
        var old = NOW.minusSeconds(3600L * 24 * 400);
        var id = codec.signFailedTicket("buyer", 7, "book", OUT_OF_STOCK, null, old);
        var view = query.execute("buyer", id);
        assertEquals(OUT_OF_STOCK, view.failCode());
        assertEquals(old, view.finalizedAt());
        assertError(FORBIDDEN, () -> query.execute("other", id));
        assertError(TICKET_NOT_FOUND, () -> query.execute("buyer", id + "X"));
        assertError(TICKET_NOT_FOUND, () -> query.execute("buyer", "broken"));
        verifyNoInteractions(cache, orders, audit);
    }

    @Test void staleQueuedCacheHealsFromAuthoritativeOrder() {
        when(cache.find(44)).thenReturn(Optional.of(PurchaseTicketView.queued(44, "buyer", 7, "book", NOW.minusSeconds(4))));
        when(orders.findByTicketId(44)).thenReturn(Optional.of(pending().withPaymentCreated("payment", NOW, NOW)));
        var view = query.execute("buyer", "44");
        assertEquals(TicketStatus.SUCCEEDED, view.status());
        assertEquals("payment", view.paymentId());
        verify(cache).putTerminal(eq(view), any());
    }

    @Test void alternateTicketHealsFromPermanentLinkEvenAfterOriginalOrderCancellation() {
        var linked = new AuditEvent(11, 7, "book", 33, "buyer", AuditEventType.DUPLICATE_TICKET, 0, "88", "44",
                "ORDER_CREATE_CONSUMER", NOW);
        var canceled = pending().withCanceled(com.xfwang1993.seckill.domain.order.CancelReason.USER_CANCEL, NOW);
        when(audit.findByBizRefAndType("88", AuditEventType.DUPLICATE_TICKET)).thenReturn(Optional.of(linked));
        when(orders.findById(33)).thenReturn(Optional.of(canceled));
        var ticket = query.execute("buyer", "88");
        assertEquals("88", ticket.ticketId());
        assertEquals(33L, ticket.orderId());
        assertEquals(canceled.status(), ticket.orderStatus());
        assertError(FORBIDDEN, () -> query.execute("other", "88"));
    }

    @Test void missingOrUnavailableRedisFallsBackToPermanentOwnerCheckedRows() {
        when(cache.find(44)).thenThrow(new IllegalStateException("redis offline"));
        when(orders.findByTicketId(44)).thenReturn(Optional.of(pending()));
        assertEquals(33L, query.execute("buyer", "44").orderId());
        assertError(FORBIDDEN, () -> query.execute("other", "44"));
        assertError(TICKET_NOT_FOUND, () -> query.execute("buyer", "999"));
        var event = new AuditEvent(1, 7, "book", 0, "buyer", AuditEventType.POST_QUEUE_FAILED, 0, "55",
                "ACTIVITY_ENDED", "CONSUMER", NOW);
        when(audit.findByBizRefAndType("55", AuditEventType.POST_QUEUE_FAILED)).thenReturn(Optional.of(event));
        assertEquals(ACTIVITY_ENDED, query.execute("buyer", "55").failCode());
    }
}
