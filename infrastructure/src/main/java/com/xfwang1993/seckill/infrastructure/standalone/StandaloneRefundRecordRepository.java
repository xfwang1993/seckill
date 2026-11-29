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
        return locked(() -> byPaymentId.values().stream()
                .filter(r -> r.status() == RefundStatus.REFUNDING && !r.nextRetryAt().isAfter(now))
                .limit(limit)
                .toList());
    }

    @Override
    public List<RefundRecord> findRefundingOlderThan(Instant createdBefore, int limit) {
        return locked(() -> byPaymentId.values().stream()
                .filter(r -> r.status() == RefundStatus.REFUNDING && !r.createdAt().isAfter(createdBefore))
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
            StandaloneTransactionAdapter.put(byPaymentId, paymentId, record.withNextRetryAt(leaseUntil));
            return true;
        });
    }

    @Override
    public void update(RefundRecord updated) {
        locked(() -> StandaloneTransactionAdapter.put(byPaymentId, updated.paymentId(), updated));
    }
}
