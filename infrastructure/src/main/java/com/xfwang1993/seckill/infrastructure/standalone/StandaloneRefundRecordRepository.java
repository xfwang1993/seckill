package com.xfwang1993.seckill.infrastructure.standalone;

import com.xfwang1993.seckill.domain.order.RefundRecord;
import com.xfwang1993.seckill.domain.order.RefundRecordRepository;
import com.xfwang1993.seckill.domain.order.RefundStatus;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

import static com.xfwang1993.seckill.infrastructure.standalone.StandaloneTransactionAdapter.locked;

/**
 * Thread-safe standalone {@link RefundRecordRepository} keyed uniquely by {@code paymentId} (T058).
 */
public final class StandaloneRefundRecordRepository implements RefundRecordRepository {

    private final Map<String, RefundRecord> byPaymentId = new ConcurrentHashMap<>();

    @Override
    public boolean insertIfAbsent(RefundRecord record) {
        return locked(() -> StandaloneTransactionAdapter.insert(byPaymentId, record.paymentId(), record));
    }

    @Override
    public Optional<RefundRecord> findByPaymentId(String paymentId) {
        return locked(() -> Optional.ofNullable(byPaymentId.get(paymentId)));
    }

    @Override
    public List<RefundRecord> findByOrderId(long orderId) {
        return locked(() -> byPaymentId.values().stream().filter(r -> r.orderId() == orderId).toList());
    }

    @Override
    public List<RefundRecord> findRefundingDue(Instant now, int limit) {
        return findRefundingDue(now, null, 0L, limit);
    }

    @Override
    public List<RefundRecord> findRefundingDue(Instant now, Instant afterNextRetryAt, long afterRefundId, int limit) {
        return locked(() -> byPaymentId.values().stream()
                .filter(r -> r.status() == RefundStatus.REFUNDING && !r.nextRetryAt().isAfter(now))
                .filter(r -> afterNextRetryAt == null || r.nextRetryAt().isAfter(afterNextRetryAt)
                        || (r.nextRetryAt().equals(afterNextRetryAt) && r.refundId() > afterRefundId))
                .sorted(java.util.Comparator.comparing(RefundRecord::nextRetryAt).thenComparingLong(RefundRecord::refundId))
                .limit(limit)
                .toList());
    }

    @Override
    public long countRefundingDue(Instant now) {
        return locked(() -> byPaymentId.values().stream()
                .filter(r -> r.status() == RefundStatus.REFUNDING && !r.nextRetryAt().isAfter(now))
                .count());
    }

    @Override
    public List<RefundRecord> findRefundingOlderThan(Instant createdBefore, int limit) {
        return findRefundingOlderThan(createdBefore, null, 0L, limit);
    }

    @Override
    public List<RefundRecord> findRefundingOlderThan(
            Instant createdBefore, Instant afterCreatedAt, long afterRefundId, int limit) {
        return locked(() -> byPaymentId.values().stream()
                .filter(r -> r.status() == RefundStatus.REFUNDING && !r.createdAt().isAfter(createdBefore))
                .filter(r -> afterCreatedAt == null || r.createdAt().isAfter(afterCreatedAt)
                        || (r.createdAt().equals(afterCreatedAt) && r.refundId() > afterRefundId))
                .sorted(java.util.Comparator.comparing(RefundRecord::createdAt).thenComparingLong(RefundRecord::refundId))
                .limit(limit)
                .toList());
    }

    @Override
    public List<RefundRecord> findFailedRefunds(long afterRefundId, int limit) {
        return locked(() -> byPaymentId.values().stream()
                .filter(r -> r.status() == RefundStatus.REFUND_FAILED && r.refundId() > afterRefundId)
                .sorted(java.util.Comparator.comparingLong(RefundRecord::refundId))
                .limit(limit)
                .toList());
    }

    @Override
    public boolean claimDue(String paymentId, Instant now, Instant leaseUntil) {
        return locked(() -> {
            RefundRecord record = byPaymentId.get(paymentId);
            if (record == null || record.status() != RefundStatus.REFUNDING || record.nextRetryAt().isAfter(now)) {
                return false;
            }
            StandaloneTransactionAdapter.put(byPaymentId, paymentId, record.withLease(leaseUntil, record.leaseVersion() + 1));
            return true;
        });
    }

    @Override
    public boolean casUpdateClaimed(RefundRecord updated, long expectedLeaseVersion) {
        return locked(() -> {
            RefundRecord current = byPaymentId.get(updated.paymentId());
            if (current == null
                    || current.refundId() != updated.refundId()
                    || current.status() != RefundStatus.REFUNDING
                    || current.leaseVersion() != expectedLeaseVersion) {
                return false;
            }
            RefundRecord next = new RefundRecord(
                    current.refundId(), current.orderId(), current.paymentId(),
                    current.reason(), current.paidAmount(), current.paidEventTime(),
                    updated.status(), updated.externalRefundId(), updated.failReason(),
                    updated.retryCount(), current.leaseVersion() + 1,
                    updated.nextRetryAt(), current.createdAt(), updated.updatedAt()
            );
            StandaloneTransactionAdapter.put(byPaymentId, updated.paymentId(), next);
            return true;
        });
    }

    @Override
    public void update(RefundRecord updated) {
        locked(() -> StandaloneTransactionAdapter.put(byPaymentId, updated.paymentId(), updated));
    }
}
