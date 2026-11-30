package com.xfwang1993.seckill.domain.order;

import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;
import com.xfwang1993.seckill.domain.shared.Money;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/**
 * Seckill order aggregate root aligned 1:1 with {@code seckill_order} (data-model.md §2.4).
 * Persists only won orders and post-order canceled orders.
 */
public record SeckillOrder(
        long orderId,
        long ticketId,
        String userId,
        long campaignId,
        String skuId,
        int quantity,
        Money activityPrice,
        OrderStatus status,
        long activeKey,
        String paymentId,
        Instant paymentCreatedAt,
        Instant payExpireTime,
        Instant paidAt,
        Instant paidEventTime,
        BigDecimal paidAmount,
        CancelReason cancelReason,
        Instant canceledAt,
        RefundStatus refundStatus,
        PaymentSyncState paymentSyncState,
        boolean paymentRpcAmbiguous,
        ChannelDeductStatus channelDeductStatus,
        boolean redisSynced,
        long version,
        Instant createdAt,
        Instant updatedAt
) {

    public static final int FIXED_QUANTITY = 1;
    public static final Duration PAYMENT_WINDOW = Duration.ofMinutes(15);

    public SeckillOrder {
        if (orderId <= 0) {
            throw new IllegalArgumentException("orderId must be positive");
        }
        if (ticketId <= 0) {
            throw new IllegalArgumentException("ticketId must be positive");
        }
        if (userId == null || userId.isBlank()) {
            throw new IllegalArgumentException("userId must not be blank");
        }
        if (campaignId <= 0) {
            throw new IllegalArgumentException("campaignId must be positive");
        }
        if (skuId == null || skuId.isBlank()) {
            throw new IllegalArgumentException("skuId must not be blank");
        }
        if (quantity != FIXED_QUANTITY) {
            throw DomainException.invalidParameter("quantity", "秒杀订单数量固定为 1");
        }
        Objects.requireNonNull(activityPrice, "activityPrice must not be null");
        Objects.requireNonNull(status, "status must not be null");
        Objects.requireNonNull(payExpireTime, "payExpireTime must not be null");
        Objects.requireNonNull(refundStatus, "refundStatus must not be null");
        Objects.requireNonNull(paymentSyncState, "paymentSyncState must not be null");
        Objects.requireNonNull(channelDeductStatus, "channelDeductStatus must not be null");
        Objects.requireNonNull(createdAt, "createdAt must not be null");
        Objects.requireNonNull(updatedAt, "updatedAt must not be null");
    }

    /**
     * Creates an initial {@link OrderStatus#PENDING_PAYMENT} order inside local DB Tx 1
     * with fallback deadline {@code createdAt + 15m} and {@code activeKey = 0}.
     */
    public static SeckillOrder createPending(
            long orderId,
            long ticketId,
            String userId,
            long campaignId,
            String skuId,
            Money activityPrice,
            Instant createdAt) {
        return new SeckillOrder(
                orderId,
                ticketId,
                userId,
                campaignId,
                skuId,
                FIXED_QUANTITY,
                activityPrice,
                OrderStatus.PENDING_PAYMENT,
                0L,
                null,
                null,
                createdAt.plus(PAYMENT_WINDOW),
                null,
                null,
                null,
                null,
                null,
                RefundStatus.NONE,
                PaymentSyncState.PENDING,
                false,
                ChannelDeductStatus.NONE,
                true,
                0L,
                createdAt,
                createdAt
        );
    }

    public boolean isOwnedBy(String candidateUserId) {
        return userId.equals(candidateUserId);
    }

    public void requireOwnedBy(String candidateUserId) {
        if (!isOwnedBy(candidateUserId)) {
            throw new DomainException(BusinessErrorCode.FORBIDDEN, "无权访问他人订单");
        }
    }

    public boolean isActive() {
        return status == OrderStatus.PENDING_PAYMENT || status == OrderStatus.PAID;
    }

    public boolean isPayExpiredAt(Instant now) {
        return !now.isBefore(payExpireTime);
    }

    public SeckillOrder withPaymentCreated(String newPaymentId, Instant newPaymentCreatedAt, Instant now) {
        return new SeckillOrder(
                orderId, ticketId, userId, campaignId, skuId, quantity, activityPrice,
                status, activeKey, newPaymentId, newPaymentCreatedAt,
                newPaymentCreatedAt.plus(PAYMENT_WINDOW),
                paidAt, paidEventTime, paidAmount, cancelReason, canceledAt, refundStatus,
                PaymentSyncState.CREATED, false, channelDeductStatus, redisSynced,
                version + 1, createdAt, now
        );
    }

    public SeckillOrder withPaymentRpcAmbiguous(Instant now) {
        return new SeckillOrder(
                orderId, ticketId, userId, campaignId, skuId, quantity, activityPrice,
                status, activeKey, paymentId, paymentCreatedAt, payExpireTime,
                paidAt, paidEventTime, paidAmount, cancelReason, canceledAt, refundStatus,
                paymentSyncState, true, channelDeductStatus, redisSynced,
                version + 1, createdAt, now
        );
    }

    public SeckillOrder withPaid(String confirmedPaymentId, Instant confirmedPaidAt, BigDecimal confirmedPaidAmount, Instant now) {
        return withPaid(confirmedPaymentId, confirmedPaidAt, confirmedPaidAt, confirmedPaidAmount, now);
    }

    public SeckillOrder withPaid(
            String confirmedPaymentId,
            Instant confirmedPaidAt,
            Instant confirmedPaidEventTime,
            BigDecimal confirmedPaidAmount,
            Instant now) {
        String effectivePaymentId = Objects.requireNonNull(confirmedPaymentId, "confirmedPaymentId");
        PaymentSyncState nextSync = (paymentCreatedAt == null && paymentRpcAmbiguous)
                ? PaymentSyncState.PENDING
                : PaymentSyncState.CREATED;
        return new SeckillOrder(
                orderId, ticketId, userId, campaignId, skuId, quantity, activityPrice,
                OrderStatus.PAID, 0L, effectivePaymentId, paymentCreatedAt, payExpireTime,
                confirmedPaidAt, confirmedPaidEventTime, confirmedPaidAmount, null, null, refundStatus,
                nextSync,
                false, ChannelDeductStatus.PENDING, redisSynced,
                version + 1, createdAt, now
        );
    }

    public SeckillOrder withCanceled(CancelReason reason, Instant now) {
        PaymentSyncState nextPaySync = (paymentId == null) ? PaymentSyncState.ABANDONED : paymentSyncState;
        return new SeckillOrder(
                orderId, ticketId, userId, campaignId, skuId, quantity, activityPrice,
                OrderStatus.CANCELED, orderId, paymentId, paymentCreatedAt, payExpireTime,
                paidAt, paidEventTime, paidAmount, reason, now, refundStatus,
                nextPaySync, paymentRpcAmbiguous, channelDeductStatus, false,
                version + 1, createdAt, now
        );
    }

    public SeckillOrder withRefundStatus(RefundStatus newRefundStatus, Instant now) {
        return new SeckillOrder(
                orderId, ticketId, userId, campaignId, skuId, quantity, activityPrice,
                status, activeKey, paymentId, paymentCreatedAt, payExpireTime,
                paidAt, paidEventTime, paidAmount, cancelReason, canceledAt, newRefundStatus,
                paymentSyncState, paymentRpcAmbiguous, channelDeductStatus, redisSynced,
                version + 1, createdAt, now
        );
    }

    public SeckillOrder withChannelDeductStatus(ChannelDeductStatus newStatus, Instant now) {
        return new SeckillOrder(
                orderId, ticketId, userId, campaignId, skuId, quantity, activityPrice,
                status, activeKey, paymentId, paymentCreatedAt, payExpireTime,
                paidAt, paidEventTime, paidAmount, cancelReason, canceledAt, refundStatus,
                paymentSyncState, paymentRpcAmbiguous, newStatus, redisSynced,
                version + 1, createdAt, now
        );
    }

    public SeckillOrder withRedisSynced(boolean synced, Instant now) {
        return new SeckillOrder(
                orderId, ticketId, userId, campaignId, skuId, quantity, activityPrice,
                status, activeKey, paymentId, paymentCreatedAt, payExpireTime,
                paidAt, paidEventTime, paidAmount, cancelReason, canceledAt, refundStatus,
                paymentSyncState, paymentRpcAmbiguous, channelDeductStatus, synced,
                version + 1, createdAt, now
        );
    }

    public SeckillOrder withUpdatedAt(Instant now) {
        return new SeckillOrder(
                orderId, ticketId, userId, campaignId, skuId, quantity, activityPrice,
                status, activeKey, paymentId, paymentCreatedAt, payExpireTime,
                paidAt, paidEventTime, paidAmount, cancelReason, canceledAt, refundStatus,
                paymentSyncState, paymentRpcAmbiguous, channelDeductStatus, redisSynced,
                version, createdAt, now
        );
    }
}
