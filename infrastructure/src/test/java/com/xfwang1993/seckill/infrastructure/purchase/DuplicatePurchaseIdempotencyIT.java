package com.xfwang1993.seckill.infrastructure.purchase;

import com.xfwang1993.seckill.application.port.PurchaseQueuePort;
import com.xfwang1993.seckill.domain.purchase.TicketStatus;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.BusinessKey;
import com.xfwang1993.seckill.domain.shared.DomainException;
import com.xfwang1993.seckill.infrastructure.MiddlewareFixtureIT;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Duplicate purchase idempotency verification (AC-2, T045, T111):
 * runs consumer concurrently during 50-way burst, verifies every returned ticket via {@code QueryPurchaseResultUseCase},
 * and confirms post-end DB fallback even after Redis {@code seckill:bk} key expires.
 */
public class DuplicatePurchaseIdempotencyIT extends MiddlewareFixtureIT {
    @Test
    void opaqueUserIdsPreserveCaseAndAccentsInTheUniqueIndexAndUserOrderList() {
        long id = campaign(3);
        for (String user : java.util.List.of("Éva", "éva", "eva")) {
            var order = place(id, user);
            assertEquals(user, order.userId());
            assertEquals(java.util.List.of(order.orderId()),
                    orders.findPageByUserId(user, 0, 20).stream().map(o -> o.orderId()).toList());
        }
        assertEquals(3, orders.findByCampaignId(id).size());
    }

    @Test
    public void replaysReferenceOneActiveOrder() throws Exception {
        long campaign = campaign(2);
        Set<String> accepted = ConcurrentHashMap.newKeySet();
        AtomicBoolean running = new AtomicBoolean(true);
        ExecutorService consumer = Executors.newSingleThreadExecutor();
        Future<?> consumerTask = consumer.submit(() -> {
            while (running.get() || !messages.isEmpty()) {
                PurchaseQueuePort.OrderCreateMessage msg = messages.poll(5, TimeUnit.MILLISECONDS);
                if (msg != null) {
                    create.execute(msg);
                }
            }
            return null;
        });

        try {
            concurrent(50, i -> {
                try {
                    accepted.add(purchase(campaign, "buyer").ticketId());
                } catch (DomainException ex) {
                    assertEquals(BusinessErrorCode.TOO_MANY_REQUESTS, ex.errorCode());
                }
            });
        } finally {
            running.set(false);
            consumerTask.get(30, TimeUnit.SECONDS);
            consumer.shutdown();
        }

        assertEquals(1, accepted.size());
        String originalTicketId = accepted.iterator().next();
        var polled = queryTicket.execute("buyer", originalTicketId);
        assertEquals(TicketStatus.SUCCEEDED, polled.status());
        assertNotNull(polled.orderId());
        var order = orders.findById(polled.orderId()).orElseThrow();

        for (int i = 0; i < 10; i++) {
            clock.advance(Duration.ofSeconds(1));
            var replay = purchase(campaign, "buyer");
            assertEquals(originalTicketId, replay.ticketId());
            assertEquals(order.orderId(), replay.orderId());
        }
        var other = place(campaign, "can-repurchase");
        cancel.cancelByUser(other.userId(), other.orderId());
        var replacement = place(campaign, other.userId());
        assertNotEquals(other.orderId(), replacement.orderId());

        paid(order);
        var afterPaid = purchase(campaign, "buyer");
        assertEquals(originalTicketId, afterPaid.ticketId());
        assertEquals(order.orderId(), afterPaid.orderId());

        // Advance past campaign end AND explicitly expire Redis bk key -> DB fallback must still return original order (T111).
        clock.advance(Duration.ofDays(10));
        redis.delete(new BusinessKey("buyer", campaign, SKU).redisBusinessKey());
        var afterEndCold = purchase(campaign, "buyer");
        assertEquals(originalTicketId, afterEndCold.ticketId());
        assertEquals(order.orderId(), afterEndCold.orderId());
        assertTrue(messages.isEmpty());
    }
}
