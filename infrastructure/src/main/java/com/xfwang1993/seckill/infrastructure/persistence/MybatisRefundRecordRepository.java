package com.xfwang1993.seckill.infrastructure.persistence;

import com.xfwang1993.seckill.domain.order.RefundReason;
import com.xfwang1993.seckill.domain.order.RefundRecord;
import com.xfwang1993.seckill.domain.order.RefundRecordRepository;
import com.xfwang1993.seckill.domain.order.RefundStatus;
import com.xfwang1993.seckill.infrastructure.persistence.mapper.AuxiliaryTableMapper;
import com.xfwang1993.seckill.infrastructure.persistence.po.SeckillPos;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * MyBatis-Plus {@link RefundRecordRepository} backed by {@code seckill_refund_record(payment_id UNIQUE)} (T058).
 */
public final class MybatisRefundRecordRepository implements RefundRecordRepository {

    private final AuxiliaryTableMapper mapper;

    public MybatisRefundRecordRepository(AuxiliaryTableMapper mapper) {
        this.mapper = Objects.requireNonNull(mapper);
    }

    @Override
    public boolean insertIfAbsent(RefundRecord record) {
        return mapper.insertRefundIgnore(toPo(record)) == 1;
    }

    @Override
    public Optional<RefundRecord> findByPaymentId(String paymentId) {
        SeckillPos.RefundRecordPo po = mapper.selectRefundByPaymentId(paymentId);
        return po == null ? Optional.empty() : Optional.of(toDomain(po));
    }

    @Override
    public List<RefundRecord> findByOrderId(long orderId) {
        return mapper.selectRefundsByOrderId(orderId).stream().map(MybatisRefundRecordRepository::toDomain).toList();
    }

    @Override
    public List<RefundRecord> findRefundingDue(Instant now, int limit) {
        return mapper.selectRefundingDue(now, limit).stream().map(MybatisRefundRecordRepository::toDomain).toList();
    }

    @Override
    public List<RefundRecord> findRefundingDue(Instant now, Instant afterNextRetryAt, long afterRefundId, int limit) {
        return mapper.selectRefundingDuePaged(now, afterNextRetryAt, afterRefundId, limit)
                .stream().map(MybatisRefundRecordRepository::toDomain).toList();
    }

    @Override
    public long countRefundingDue(Instant now) {
        return mapper.countRefundingDue(now);
    }

    @Override
    public List<RefundRecord> findRefundingOlderThan(Instant createdBefore, int limit) {
        return mapper.selectRefundingOlderThan(createdBefore, limit).stream().map(MybatisRefundRecordRepository::toDomain).toList();
    }

    @Override
    public List<RefundRecord> findRefundingOlderThan(
            Instant createdBefore, Instant afterCreatedAt, long afterRefundId, int limit) {
        return mapper.selectRefundingOlderThanPaged(createdBefore, afterCreatedAt, afterRefundId, limit)
                .stream().map(MybatisRefundRecordRepository::toDomain).toList();
    }

    @Override
    public List<RefundRecord> findFailedRefunds(long afterRefundId, int limit) {
        return mapper.selectFailedRefundsPaged(afterRefundId, limit)
                .stream().map(MybatisRefundRecordRepository::toDomain).toList();
    }

    @Override
    public boolean claimDue(String paymentId, Instant now, Instant leaseUntil) {
        return mapper.claimRefund(paymentId, now, leaseUntil) == 1;
    }

    @Override
    public boolean casUpdateClaimed(RefundRecord updated, long expectedLeaseVersion) {
        return mapper.casUpdateClaimedRefund(toPo(updated), expectedLeaseVersion) == 1;
    }

    @Override
    public void update(RefundRecord updated) {
        mapper.updateRefundExplicit(toPo(updated));
    }

    private static SeckillPos.RefundRecordPo toPo(RefundRecord r) {
        SeckillPos.RefundRecordPo po = new SeckillPos.RefundRecordPo();
        po.refundId = r.refundId();
        po.orderId = r.orderId();
        po.paymentId = r.paymentId();
        po.reason = r.reason().name();
        po.paidAmount = r.paidAmount();
        po.paidEventTime = r.paidEventTime();
        po.status = r.status().name();
        po.externalRefundId = r.externalRefundId();
        po.failReason = r.failReason();
        po.retryCount = r.retryCount();
        po.leaseVersion = r.leaseVersion();
        po.nextRetryAt = r.nextRetryAt();
        po.createdAt = r.createdAt();
        po.updatedAt = r.updatedAt();
        return po;
    }

    private static RefundRecord toDomain(SeckillPos.RefundRecordPo po) {
        return new RefundRecord(
                po.refundId, po.orderId, po.paymentId,
                RefundReason.valueOf(po.reason), po.paidAmount, po.paidEventTime,
                RefundStatus.valueOf(po.status),
                po.externalRefundId, po.failReason,
                po.retryCount == null ? 0 : po.retryCount,
                po.leaseVersion == null ? 0L : po.leaseVersion,
                po.nextRetryAt, po.createdAt, po.updatedAt
        );
    }
}
