package com.xfwang1993.seckill.domain.order;

import java.time.Instant;
import java.util.Objects;

/**
 * Authoritative refund record keyed uniquely by {@code paymentId} (FR-10.3, FR-15, BR-15 ③).
 */
public record RefundRecord(
        long refundId,
        long orderId,
        String paymentId,
        RefundReason reason,
        RefundStatus status,
        String externalRefundId,
        String failReason,
        int retryCount,
        Instant nextRetryAt,
        Instant createdAt,
        Instant updatedAt
) {

    public RefundRecord {
        if (refundId <= 0) {
            throw new IllegalArgumentException("refundId must be positive");
        }
        if (orderId <= 0) {
            throw new IllegalArgumentException("orderId must be positive");
        }
        if (paymentId == null || paymentId.isBlank()) {
            throw new IllegalArgumentException("paymentId must not be blank");
        }
        Objects.requireNonNull(reason, "reason must not be null");
        Objects.requireNonNull(status, "status must not be null");
        Objects.requireNonNull(nextRetryAt, "nextRetryAt must not be null");
        Objects.requireNonNull(createdAt, "createdAt must not be null");
        Objects.requireNonNull(updatedAt, "updatedAt must not be null");
    }

    public static RefundRecord createInitial(long refundId, long orderId, String paymentId, RefundReason reason, Instant now) {
        return new RefundRecord(
                refundId, orderId, paymentId, reason, RefundStatus.REFUNDING,
                null, null, 0, now, now, now
        );
    }

    public RefundRecord markRefunded(String extRefundId, Instant now) {
        return new RefundRecord(
                refundId, orderId, paymentId, reason, RefundStatus.REFUNDED,
                extRefundId, null, retryCount, nextRetryAt, createdAt, now
        );
    }

    public RefundRecord markFailed(String reasonText, Instant now) {
        return new RefundRecord(
                refundId, orderId, paymentId, reason, RefundStatus.REFUND_FAILED,
                externalRefundId, reasonText, retryCount, nextRetryAt, createdAt, now
        );
    }

    public RefundRecord withNextRetryAt(Instant nextRetry) {
        return new RefundRecord(refundId, orderId, paymentId, reason, status, externalRefundId,
                failReason, retryCount, nextRetry, createdAt, updatedAt);
    }

    public RefundRecord scheduleRetry(Instant nextRetry, String lastError, Instant now) {
        return new RefundRecord(
                refundId, orderId, paymentId, reason, RefundStatus.REFUNDING,
                externalRefundId, lastError, retryCount + 1, nextRetry, createdAt, now
        );
    }
}
