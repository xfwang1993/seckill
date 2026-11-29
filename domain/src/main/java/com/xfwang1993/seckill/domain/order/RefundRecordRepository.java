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

    List<RefundRecord> findRefundingOlderThan(Instant createdBefore, int limit);

    /** Claims a due REFUNDING row until leaseUntil to serialize callback, timer and reconciliation workers. */
    boolean claimDue(String paymentId, Instant now, Instant leaseUntil);

    void update(RefundRecord updated);
}
