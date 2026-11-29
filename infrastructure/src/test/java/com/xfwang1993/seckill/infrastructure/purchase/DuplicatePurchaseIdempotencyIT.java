package com.xfwang1993.seckill.infrastructure.purchase;

import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;
import com.xfwang1993.seckill.infrastructure.MiddlewareFixtureIT;
import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import static org.junit.jupiter.api.Assertions.*;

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
        concurrent(50, i -> {
            try {
                accepted.add(purchase(campaign, "buyer").ticketId());
            } catch (DomainException ex) {
                assertEquals(BusinessErrorCode.TOO_MANY_REQUESTS, ex.errorCode());
            }
        });
        assertEquals(1, accepted.size());
        assertEquals(1, messages.size());
        var order = create.execute(messages.remove()).orElseThrow();
        for (int i = 0; i < 10; i++) {
            clock.advance(Duration.ofSeconds(1));
            assertEquals(Long.toString(order.ticketId()), purchase(campaign, "buyer").ticketId());
        }
        var other = place(campaign, "can-repurchase");
        cancel.cancelByUser(other.userId(), other.orderId());
        var replacement = place(campaign, other.userId());
        assertNotEquals(other.orderId(), replacement.orderId());
        paid(order);
        assertEquals(order.orderId(), purchase(campaign, "buyer").orderId());
        clock.advance(Duration.ofDays(10));
        assertEquals(order.orderId(), purchase(campaign, "buyer").orderId());
        assertTrue(messages.isEmpty());
    }
}
