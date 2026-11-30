package com.xfwang1993.seckill.infrastructure.standalone;

import com.xfwang1993.seckill.application.port.PaymentGatewayPort;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Default standalone {@link PaymentGatewayPort} supporting idempotent payment creation, live status query,
 * synchronous idempotent refund, ledger queries, and fault-injection switches for verification.
 */
public final class StandalonePaymentAdapter implements PaymentGatewayPort {

    private record PaymentEntry(
            String paymentId,
            long orderId,
            String userId,
            String skuId,
            int quantity,
            Instant createdAt,
            RemotePaymentStatus paymentStatus,
            Instant paidAt,
            BigDecimal paidAmount,
            RemoteRefundStatus refundStatus
    ) {
    }

    private final Clock clock;
    private final Map<Long, PaymentEntry> byOrderId = new ConcurrentHashMap<>();
    private final Map<String, PaymentEntry> byPaymentId = new ConcurrentHashMap<>();
    private final Map<String, RefundGatewayResult> refundsByPaymentId = new ConcurrentHashMap<>();
    private final AtomicLong seq = new AtomicLong(1);
    private final AtomicBoolean createUnavailable = new AtomicBoolean(false);
    private final AtomicBoolean queryUnavailable = new AtomicBoolean(false);
    private final AtomicBoolean refundUnavailable = new AtomicBoolean(false);
    private final AtomicBoolean forceRefundFailed = new AtomicBoolean(false);
    private final AtomicLong refundInvocationCount = new AtomicLong(0);

    public StandalonePaymentAdapter(Clock clock) {
        this.clock = Objects.requireNonNull(clock);
    }

    public void setCreateUnavailable(boolean unavailable) {
        this.createUnavailable.set(unavailable);
    }

    public void setQueryUnavailable(boolean unavailable) {
        this.queryUnavailable.set(unavailable);
    }

    public void setRefundUnavailable(boolean unavailable) {
        this.refundUnavailable.set(unavailable);
    }

    public void setForceRefundFailed(boolean failed) {
        this.forceRefundFailed.set(failed);
    }

    public long getRefundInvocationCount() {
        return refundInvocationCount.get();
    }

    public void markRemotePaid(String paymentId, long orderId, Instant paidAt, BigDecimal paidAmount) {
        PaymentEntry existing = byPaymentId.get(paymentId);
        PaymentEntry updated = new PaymentEntry(
                paymentId,
                orderId,
                existing != null ? existing.userId() : "unknown",
                existing != null ? existing.skuId() : "unknown",
                1,
                existing != null ? existing.createdAt() : paidAt,
                RemotePaymentStatus.PAID,
                paidAt,
                paidAmount,
                existing != null ? existing.refundStatus() : null
        );
        byPaymentId.put(paymentId, updated);
        byOrderId.putIfAbsent(orderId, updated);
    }

    @Override
    public CreatePaymentResult createPayment(long orderId, String userId, String skuId, int quantity) {
        if (createUnavailable.get()) {
            throw new DomainException(BusinessErrorCode.PAYMENT_UNAVAILABLE, "支付建单服务暂不可用");
        }
        PaymentEntry existing = byOrderId.get(orderId);
        if (existing != null) {
            return new CreatePaymentResult(existing.paymentId(), existing.createdAt(), true);
        }
        Instant now = clock.instant();
        String paymentId = "PAY-" + orderId + "-" + seq.getAndIncrement();
        PaymentEntry created = new PaymentEntry(
                paymentId, orderId, userId, skuId, quantity, now, RemotePaymentStatus.UNPAID, null, null, null);
        PaymentEntry raced = byOrderId.putIfAbsent(orderId, created);
        if (raced != null) {
            return new CreatePaymentResult(raced.paymentId(), raced.createdAt(), true);
        }
        byPaymentId.put(paymentId, created);
        return new CreatePaymentResult(paymentId, now, false);
    }

    @Override
    public PaymentStatusSnapshot queryPaymentStatus(String paymentId) {
        if (queryUnavailable.get()) {
            throw new DomainException(BusinessErrorCode.PAYMENT_UNAVAILABLE, "支付状态查询服务暂不可用");
        }
        PaymentEntry entry = byPaymentId.get(paymentId);
        if (entry == null) {
            return new PaymentStatusSnapshot(paymentId, 0L, RemotePaymentStatus.NOT_FOUND, null, null);
        }
        return new PaymentStatusSnapshot(entry.paymentId(), entry.orderId(), entry.paymentStatus(), entry.paidAt(), entry.paidAmount());
    }

    @Override
    public RefundGatewayResult refund(String paymentId, long orderId, String reason) {
        refundInvocationCount.incrementAndGet();
        if (refundUnavailable.get()) {
            throw new DomainException(BusinessErrorCode.PAYMENT_UNAVAILABLE, "退款服务暂不可用");
        }
        RefundGatewayResult existing = refundsByPaymentId.get(paymentId);
        if (existing != null && existing.status() == RemoteRefundStatus.REFUNDED) {
            return existing;
        }
        if (forceRefundFailed.get()) {
            RefundGatewayResult failed = new RefundGatewayResult(paymentId, null, RemoteRefundStatus.REFUND_FAILED, "FORCED_REFUND_FAILED");
            refundsByPaymentId.put(paymentId, failed);
            return failed;
        }
        RefundGatewayResult refunded = new RefundGatewayResult(paymentId, "RF-" + paymentId, RemoteRefundStatus.REFUNDED, null);
        refundsByPaymentId.put(paymentId, refunded);
        PaymentEntry entry = byPaymentId.get(paymentId);
        if (entry != null) {
            byPaymentId.put(paymentId, new PaymentEntry(
                    entry.paymentId(), entry.orderId(), entry.userId(), entry.skuId(), entry.quantity(),
                    entry.createdAt(), entry.paymentStatus(), entry.paidAt(), entry.paidAmount(), RemoteRefundStatus.REFUNDED));
        }
        return refunded;
    }

    @Override
    public List<PaymentReconciliationRecord> queryPaymentReconciliationRecords(Instant start, Instant end) {
        return byPaymentId.values().stream()
                .filter(e -> {
                    Instant ts = e.paidAt() != null ? e.paidAt() : e.createdAt();
                    return (start == null || !ts.isBefore(start)) && (end == null || !ts.isAfter(end));
                })
                .map(e -> new PaymentReconciliationRecord(
                        e.paymentId(), e.orderId(), e.paymentStatus(), e.refundStatus(), e.paidAt(), e.paidAmount()))
                .toList();
    }
}
