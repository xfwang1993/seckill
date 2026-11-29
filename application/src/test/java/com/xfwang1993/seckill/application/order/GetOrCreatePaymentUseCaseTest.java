package com.xfwang1993.seckill.application.order;

import com.xfwang1993.seckill.application.port.*;
import com.xfwang1993.seckill.application.support.Fixtures.Transactions;
import com.xfwang1993.seckill.domain.order.SeckillOrder;
import com.xfwang1993.seckill.domain.order.SeckillOrderRepository;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

import static com.xfwang1993.seckill.application.support.Fixtures.*;
import static com.xfwang1993.seckill.domain.shared.BusinessErrorCode.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class GetOrCreatePaymentUseCaseTest {
    final SeckillOrderRepository orders = mock(SeckillOrderRepository.class);
    final PaymentGatewayPort gateway = mock(PaymentGatewayPort.class);
    final Transactions tx = new Transactions();
    final Clock later = Clock.fixed(NOW.plusSeconds(120), ZoneOffset.UTC);
    final GetOrCreatePaymentUseCase payments = new GetOrCreatePaymentUseCase(orders, gateway,
            mock(TicketCachePort.class), mock(UserRateLimitPort.class), tx, later);

    @Test void failedCreateIsRetriedWithSameKeyAndGetsFullWindowFromGatewayCreation() {
        var stored = new AtomicReference<>(pending());
        when(orders.findById(33)).thenAnswer(call -> Optional.of(stored.get()));
        var created = later.instant();
        when(orders.markPaymentRpcAmbiguous(33, created)).thenAnswer(call -> {
            assertTrue(tx.active);
            stored.updateAndGet(order -> order.withPaymentRpcAmbiguous(created));
            return true;
        });
        var expires = created.plus(SeckillOrder.PAYMENT_WINDOW);
        when(gateway.createPayment(33, "buyer", "book", 1)).thenThrow(new IllegalStateException("timeout"))
                .thenAnswer(call -> {
                    assertFalse(tx.active);
                    return new PaymentGatewayPort.CreatePaymentResult("pay", created, false);
                });
        when(orders.markPaymentCreated(33, "pay", created, expires, created)).thenAnswer(call -> {
            assertTrue(tx.active);
            stored.updateAndGet(order -> order.withPaymentCreated("pay", created, created));
            return true;
        });
        assertError(PAYMENT_UNAVAILABLE, () -> payments.execute("buyer", 33));
        var sequence = inOrder(orders, gateway);
        sequence.verify(orders).markPaymentRpcAmbiguous(33, created);
        sequence.verify(gateway).createPayment(33, "buyer", "book", 1);
        assertTrue(payments.compensateAsync(33));
        assertEquals(new GetOrCreatePaymentUseCase.PaymentInfo(33, "pay", expires), payments.execute("buyer", 33));
        assertTrue(payments.compensateAsync(33));
        verify(gateway, times(2)).createPayment(33, "buyer", "book", 1);
        verifyNoMoreInteractions(gateway);
    }

    @Test void unavailableIntentWriteNeverStartsAnUntrackedRemotePayment() {
        when(orders.findById(33)).thenReturn(Optional.of(pending()));
        when(orders.markPaymentRpcAmbiguous(33, later.instant())).thenThrow(new IllegalStateException("db"));
        assertThrows(IllegalStateException.class, () -> payments.execute("buyer", 33));
        assertThrows(IllegalStateException.class, () -> payments.compensateAsync(33));
        verifyNoInteractions(gateway);
    }

    @Test void expiredUnauthorizedAndTerminalOrdersNeverCreatePayment() {
        var expired = SeckillOrder.createPending(33, 44, "buyer", 7, "book", pending().activityPrice(), NOW.minusSeconds(900));
        when(orders.findById(33)).thenReturn(Optional.of(expired));
        assertError(FORBIDDEN, () -> payments.execute("other", 33));
        assertError(INVALID_STATE, () -> payments.execute("buyer", 33));
        assertTrue(payments.compensateAsync(33));
        verify(orders).markPaymentSyncAbandoned(33, later.instant());
        verifyNoInteractions(gateway);
    }
}
