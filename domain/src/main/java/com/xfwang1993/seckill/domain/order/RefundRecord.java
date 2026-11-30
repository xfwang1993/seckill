package com.xfwang1993.seckill.domain.order;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Objects;

/**
 * Authoritative refund record keyed uniquely by {@code paymentId} (FR-10.3, FR-15, BR-15 ③, T099, T100, T127).
 */
public record RefundRecord(
        long refundId,
        long orderId,
        String paymentId,
        RefundReason reason,
        BigDecimal paidAmount,
        Instant paidEventTime,
        RefundStatus status,
        String externalRefundId,
        String failReason,
        int retryCount,
        long leaseVersion,
        Instant nextRetryAt,
        Instant createdAt,
        Instant updatedAt
) {

    public static final int MAX_FAIL_REASON_LENGTH = 255;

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
        if (leaseVersion < 0) {
            throw new IllegalArgumentException("leaseVersion must not be negative");
        }
        Objects.requireNonNull(reason, "reason must not be null");
        Objects.requireNonNull(status, "status must not be null");
        Objects.requireNonNull(nextRetryAt, "nextRetryAt must not be null");
        Objects.requireNonNull(createdAt, "createdAt must not be null");
        Objects.requireNonNull(updatedAt, "updatedAt must not be null");
        failReason = truncateFailReason(failReason);
    }

    public static RefundRecord createInitial(long refundId, long orderId, String paymentId, RefundReason reason, Instant now) {
        return createInitial(refundId, orderId, paymentId, reason, null, null, now);
    }

    public static RefundRecord createInitial(
            long refundId,
            long orderId,
            String paymentId,
            RefundReason reason,
            BigDecimal paidAmount,
            Instant paidEventTime,
            Instant now) {
        return new RefundRecord(
                refundId, orderId, paymentId, reason, paidAmount, paidEventTime,
                RefundStatus.REFUNDING, null, null, 0, 0L, now, now, now
        );
    }

    public RefundRecord markRefunded(String extRefundId, Instant now) {
        return new RefundRecord(
                refundId, orderId, paymentId, reason, paidAmount, paidEventTime,
                RefundStatus.REFUNDED, extRefundId, null, retryCount, leaseVersion + 1, nextRetryAt, createdAt, now
        );
    }

    public RefundRecord markFailed(String reasonText, Instant now) {
        return new RefundRecord(
                refundId, orderId, paymentId, reason, paidAmount, paidEventTime,
                RefundStatus.REFUND_FAILED, externalRefundId, truncateFailReason(reasonText),
                retryCount, leaseVersion + 1, nextRetryAt, createdAt, now
        );
    }

    public RefundRecord withNextRetryAt(Instant nextRetry) {
        return withLease(nextRetry, leaseVersion + 1);
    }

    public RefundRecord withLease(Instant nextRetry, long newLeaseVersion) {
        return new RefundRecord(
                refundId, orderId, paymentId, reason, paidAmount, paidEventTime,
                status, externalRefundId, failReason, retryCount, newLeaseVersion, nextRetry, createdAt, updatedAt
        );
    }

    public RefundRecord scheduleRetry(Instant nextRetry, String lastError, Instant now) {
        return new RefundRecord(
                refundId, orderId, paymentId, reason, paidAmount, paidEventTime,
                RefundStatus.REFUNDING, externalRefundId, truncateFailReason(lastError),
                retryCount + 1, leaseVersion + 1, nextRetry, createdAt, now
        );
    }

    public static String truncateFailReason(String reasonText) {
        if (reasonText == null || reasonText.length() <= MAX_FAIL_REASON_LENGTH) {
            return reasonText;
        }
        return reasonText.substring(0, MAX_FAIL_REASON_LENGTH);
    }
}
