package com.xfwang1993.seckill.application.port;

import java.time.Instant;

/**
 * Synchronous broker-confirmed RocketMQ producer port for winning purchase order creation ({@code seckill-order-create}).
 */
public interface PurchaseQueuePort {

    record OrderCreateMessage(
            long ticketId,
            String userId,
            long campaignId,
            String skuId,
            Instant acceptedAt,
            String traceId
    ) {
    }

    /**
     * Publishes winning order creation event with broker acknowledgment.
     * Throws runtime exception on failure so caller immediately rolls back Redis pre-deduction.
     */
    void publishOrderCreateSync(OrderCreateMessage message);
}
