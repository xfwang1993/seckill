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
     * Typed send failure distinguishing definite client-side non-delivery ({@code ambiguous=false})
     * from uncertain broker acknowledgment ({@code ambiguous=true}, e.g., timeout / network reset).
     */
    final class PublishException extends RuntimeException {
        private final boolean ambiguous;

        public PublishException(boolean ambiguous, String message, Throwable cause) {
            super(message, cause);
            this.ambiguous = ambiguous;
        }

        public PublishException(boolean ambiguous, String message) {
            super(message);
            this.ambiguous = ambiguous;
        }

        public boolean isAmbiguous() {
            return ambiguous;
        }
    }

    /**
     * Publishes winning order creation event with broker acknowledgment.
     * Throws {@link PublishException} (or runtime exception) on failure; callers must fence ambiguous deliveries
     * before rolling back Redis pre-deduction (T092).
     */
    void publishOrderCreateSync(OrderCreateMessage message);
}
