package com.xfwang1993.seckill.application.port;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

/**
 * Outbound port to the external payment system (C-14, C-15, C-18, FR-9, FR-11.2, FR-15).
 */
public interface PaymentGatewayPort {

    record CreatePaymentResult(String paymentId, Instant createdAt, boolean alreadyExisted) {
    }

    enum RemotePaymentStatus {
        UNPAID,
        PAID,
        FAILED,
        CLOSED,
        NOT_FOUND,
        UNKNOWN
    }

    record PaymentStatusSnapshot(
            String paymentId,
            long orderId,
            RemotePaymentStatus status,
            Instant paidAt,
            BigDecimal paidAmount
    ) {
    }

    enum RemoteRefundStatus {
        REFUNDED,
        REFUND_FAILED,
        PROCESSING
    }

    record RefundGatewayResult(
            String paymentId,
            String externalRefundId,
            RemoteRefundStatus status,
            String failReason
    ) {
    }

    record PaymentReconciliationRecord(
            String paymentId,
            long orderId,
            RemotePaymentStatus paymentStatus,
            RemoteRefundStatus refundStatus,
            Instant paidAt,
            BigDecimal paidAmount
    ) {
    }

    /**
     * Creates a payment order passing ONLY {@code idempotencyKey=orderId}, {@code userId}, {@code skuId},
     * and {@code quantity=1} (no payable amount calculation, C-14).
     */
    CreatePaymentResult createPayment(long orderId, String userId, String skuId, int quantity);

    /**
     * Queries live payment status before timeout cancellation and during incremental reconciliation (FR-11.2).
     */
    PaymentStatusSnapshot queryPaymentStatus(String paymentId);

    /**
     * Synchronous refund request idempotent by {@code paymentId} (FR-15, BR-15).
     */
    RefundGatewayResult refund(String paymentId, long orderId, String reason);

    /**
     * Fetches payment/refund reconciliation ledger for L3 & T+1 bidirectional reconciliation.
     */
    List<PaymentReconciliationRecord> queryPaymentReconciliationRecords(Instant start, Instant end);
}
