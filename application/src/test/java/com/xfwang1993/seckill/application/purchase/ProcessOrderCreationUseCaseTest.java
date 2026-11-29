package com.xfwang1993.seckill.application.purchase;

import com.xfwang1993.seckill.application.port.*;
import com.xfwang1993.seckill.application.support.Fixtures.Transactions;
import com.xfwang1993.seckill.domain.audit.*;
import com.xfwang1993.seckill.domain.campaign.CampaignRepository;
import com.xfwang1993.seckill.domain.order.*;
import com.xfwang1993.seckill.domain.shared.BusinessKey;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

import static com.xfwang1993.seckill.application.support.Fixtures.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class ProcessOrderCreationUseCaseTest {
    final CampaignRepository campaigns = mock(CampaignRepository.class);
    final SeckillOrderRepository orders = mock(SeckillOrderRepository.class);
    final AuditEventRepository audit = mock(AuditEventRepository.class);
    final PaymentGatewayPort payment = mock(PaymentGatewayPort.class);
    final QuotaReservationPort quota = mock(QuotaReservationPort.class);
    final UserRateLimitPort rate = mock(UserRateLimitPort.class);
    final TicketCachePort tickets = mock(TicketCachePort.class);
    final OrderAsyncEventPort events = mock(OrderAsyncEventPort.class);
    final Transactions tx = new Transactions();
    final PurchaseMetricsPort metrics = mock(PurchaseMetricsPort.class);
    final ProcessOrderCreationUseCase create = new ProcessOrderCreationUseCase(campaigns, orders, audit, payment,
            quota, rate, tickets, events, tx, metrics, new AtomicLong(33)::getAndIncrement, CLOCK);
    final PurchaseQueuePort.OrderCreateMessage message = new PurchaseQueuePort.OrderCreateMessage(44, "buyer", 7,
            "book", NOW.minusMillis(1), null);

    @Test void processingAtExclusiveEndRejectsAndCreatesPermanentFailure() {
        when(campaigns.findById(7)).thenReturn(Optional.of(campaign(7, NOW.minusSeconds(30), NOW)));
        assertTrue(create.execute(message).isEmpty());
        verify(quota).rollbackReservation(7, "book", 44);
        verify(rate).releaseQueuedHold(new BusinessKey("buyer", 7, "book"), 44);
        verify(audit).saveIgnore(argThat(e -> e.eventType() == AuditEventType.POST_QUEUE_FAILED && e.bizRefId().equals("44")));
        verifyNoInteractions(payment);
        verify(campaigns, never()).deductOneStock(anyLong(), anyString());
    }

    @Test void winningOrderSurvivesPaymentOutageAndQueuesCompensationOutsideTransaction() {
        when(campaigns.findById(7)).thenReturn(Optional.of(campaign(7, NOW, NOW.plusSeconds(30))));
        when(campaigns.deductOneStock(7, "book")).thenReturn(true);
        when(orders.insert(any())).thenAnswer(call -> {
            assertTrue(tx.active);
            return SeckillOrderRepository.InsertResult.INSERTED;
        });
        when(orders.markPaymentRpcAmbiguous(33, NOW)).thenAnswer(call -> {
            assertTrue(tx.active);
            return true;
        });
        when(payment.createPayment(33, "buyer", "book", 1)).thenAnswer(call -> {
            assertFalse(tx.active);
            throw new IllegalStateException("unavailable");
        });
        var order = create.execute(message).orElseThrow();
        assertEquals(OrderStatus.PENDING_PAYMENT, order.status());
        assertTrue(order.paymentRpcAmbiguous());
        var chronological = inOrder(orders, payment);
        chronological.verify(orders).markPaymentRpcAmbiguous(33, NOW);
        chronological.verify(payment).createPayment(33, "buyer", "book", 1);
        verify(events).publishPaymentCreate(33, Duration.ofSeconds(5));
        verify(metrics).recordPurchaseFinalized(true);
        verify(quota, never()).rollbackReservation(anyLong(), any(), anyLong());
    }

    @Test void racingReplayOfLastUnitReturnsTheCommittedOrderAndDoesNotRestoreItsStock() {
        var order = pending().withPaymentCreated("pay", NOW, NOW);
        when(campaigns.findById(7)).thenReturn(Optional.of(campaign(7, NOW, NOW.plusSeconds(300))));
        when(orders.findByTicketId(44)).thenReturn(Optional.empty(), Optional.empty(), Optional.of(order));
        when(campaigns.deductOneStock(7, "book")).thenReturn(false);
        assertEquals(order, create.execute(message).orElseThrow());
        verify(quota, never()).rollbackReservation(anyLong(), any(), anyLong());
        verify(tickets).putTerminal(argThat(t -> t.orderId() == 33), any());
    }

    @Test void replayOfTerminalFailureAfterStockRestorationDoesNotCreateAnOrder() {
        var failed = new AuditEvent(11, 7, "book", 0, "buyer", AuditEventType.POST_QUEUE_FAILED, 0, "44",
                "OUT_OF_STOCK", "ORDER_CREATE_CONSUMER", NOW);
        when(audit.findByBizRefAndType("44", AuditEventType.POST_QUEUE_FAILED)).thenReturn(Optional.of(failed));
        assertTrue(create.execute(message).isEmpty());
        verifyNoInteractions(payment, campaigns);
        verify(orders, never()).insert(any());
        verify(metrics, never()).recordPurchaseFinalized(anyBoolean());
    }

    @Test void activeKeyConflictPersistsAliasAndRollsBackOnlyExtraReservation() {
        var original = com.xfwang1993.seckill.domain.order.SeckillOrder.createPending(91, 83, "buyer", 7, "book",
                pending().activityPrice(), NOW);
        when(campaigns.findById(7)).thenReturn(Optional.of(campaign(7, NOW, NOW.plusSeconds(300))));
        when(campaigns.deductOneStock(7, "book")).thenReturn(true);
        when(orders.insert(any())).thenReturn(SeckillOrderRepository.InsertResult.DUPLICATE_ACTIVE_BIZ_KEY);
        when(orders.findActiveByBusinessKey("buyer", 7, "book")).thenReturn(Optional.of(original));
        assertEquals(original, create.execute(message).orElseThrow());
        verify(audit).saveIgnore(argThat(e -> e.eventType() == AuditEventType.DUPLICATE_TICKET
                && e.orderId() == 91 && e.bizRefId().equals("44")));
        verify(quota).rollbackReservation(7, "book", 44);
        verify(campaigns).restoreOneStock(7, "book");
        verify(rate).rebindQueuedHold(new BusinessKey("buyer", 7, "book"), 44, 83);
        verify(tickets).putTerminal(argThat(t -> t.ticketId().equals("44") && t.orderId() == 91), any());
    }

    @Test void expiredOriginalMessageReplayCannotCreateANewPayment() {
        var expired = SeckillOrder.createPending(33, 44, "buyer", 7, "book",
                pending().activityPrice(), NOW.minus(SeckillOrder.PAYMENT_WINDOW));
        when(orders.findByTicketId(44)).thenReturn(Optional.of(expired));
        assertEquals(expired, create.execute(message).orElseThrow());
        verifyNoInteractions(payment);
        verify(orders, never()).markPaymentRpcAmbiguous(anyLong(), any());
    }

    @Test void persistedTicketReplayDoesNotReserveTwice() {
        var order = pending().withPaymentCreated("pay", NOW, NOW);
        when(orders.findByTicketId(44)).thenReturn(Optional.of(order));
        assertEquals(order, create.execute(message).orElseThrow());
        verifyNoInteractions(campaigns, payment);
        verify(orders, never()).insert(any());
        verify(metrics, never()).recordPurchaseFinalized(anyBoolean());
    }
}
