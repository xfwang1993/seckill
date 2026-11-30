package com.xfwang1993.seckill.domain.order;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * Authoritative persistence contract for {@link RefundRecord} with {@code payment_id UNIQUE} idempotency.
 */
public interface RefundRecordRepository {

    /**
     * Inserts a new refund record if no record exists for {@code record.paymentId()}.
     *
     * @return true if inserted newly, false if a record for this {@code paymentId} already existed
     */
    boolean insertIfAbsent(RefundRecord record);

    Optional<RefundRecord> findByPaymentId(String paymentId);

    List<RefundRecord> findByOrderId(long orderId);

    List<RefundRecord> findRefundingDue(Instant now, int limit);

    default List<RefundRecord> findRefundingDue(Instant now, Instant afterNextRetryAt, long afterRefundId, int limit) {
        return afterNextRetryAt == null ? findRefundingDue(now, limit) : List.of();
    }

    default long countRefundingDue(Instant now) {
        return findRefundingDue(now, 10_000).size();
    }

    List<RefundRecord> findRefundingOlderThan(Instant createdBefore, int limit);

    default List<RefundRecord> findRefundingOlderThan(
            Instant createdBefore, Instant afterCreatedAt, long afterRefundId, int limit) {
        return afterCreatedAt == null ? findRefundingOlderThan(createdBefore, limit) : List.of();
    }

    /** Paginated scan of terminal REFUND_FAILED rows for P0 reconciliation tracking (T108). */
    default List<RefundRecord> findFailedRefunds(long afterRefundId, int limit) {
        return List.of();
    }

    /** Claims a due REFUNDING row until leaseUntil and bumps its leaseVersion to serialize workers. */
    boolean claimDue(String paymentId, Instant now, Instant leaseUntil);

    /**
     * Atomically updates a claimed {@code REFUNDING} row only if {@code status = 'REFUNDING'} and
     * {@code lease_version = expectedLeaseVersion}, preventing stale lease holders from overwriting
     * terminal states or newer leases and explicitly clearing {@code fail_reason} on {@code REFUNDED} (T099, T127).
     */
    boolean casUpdateClaimed(RefundRecord updated, long expectedLeaseVersion);

    void update(RefundRecord updated);
}
