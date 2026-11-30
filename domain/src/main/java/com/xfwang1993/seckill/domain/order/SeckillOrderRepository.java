package com.xfwang1993.seckill.domain.order;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * Authoritative persistence contract for {@link SeckillOrder} supporting CAS transitions and sparse async scans.
 */
public interface SeckillOrderRepository {

    enum InsertResult {
        INSERTED,
        DUPLICATE_TICKET,
        DUPLICATE_ACTIVE_BIZ_KEY
    }

    InsertResult insert(SeckillOrder order);

    Optional<SeckillOrder> findById(long orderId);

    Optional<SeckillOrder> findByTicketId(long ticketId);

    Optional<SeckillOrder> findActiveByBusinessKey(String userId, long campaignId, String skuId);

    Optional<SeckillOrder> findByPaymentId(String paymentId);

    List<SeckillOrder> findPageByUserId(String userId, long offset, int limit);

    long countByUserId(String userId);

    /**
     * Atomic CAS update attaching payment info and resetting {@code pay_expire_time = paymentCreatedAt + 15m}.
     */
    boolean markPaymentCreated(long orderId, String paymentId, Instant paymentCreatedAt, Instant payExpireTime, Instant updatedAt);

    /** Records intent durably before starting an external create, only within the open payment window. */
    boolean markPaymentRpcAmbiguous(long orderId, Instant updatedAt);

    boolean markPaymentSyncAbandoned(long orderId, Instant updatedAt);

    /**
     * Atomic CAS {@code PENDING_PAYMENT -> PAID} setting {@code channel_deduct_status = 'PENDING'},
     * recording {@code paid_at} as the first locally processed timestamp and {@code paid_event_time}
     * as the upstream payment event timestamp (T100).
     */
    boolean casTransitionToPaid(
            long orderId,
            String paymentId,
            Instant paidAt,
            Instant paidEventTime,
            BigDecimal paidAmount,
            Instant updatedAt);

    default boolean casTransitionToPaid(long orderId, String paymentId, Instant paidAt, BigDecimal paidAmount, Instant updatedAt) {
        return casTransitionToPaid(orderId, paymentId, paidAt, paidAt, paidAmount, updatedAt);
    }

    /**
     * Atomic CAS {@code PENDING_PAYMENT -> CANCELED} setting {@code active_key = order_id} and {@code redis_synced = 0}.
     */
    boolean casTransitionToCanceled(long orderId, CancelReason reason, Instant canceledAt, Instant updatedAt);

    boolean casCancelVerifiedTimeout(long orderId, long verifiedVersion, Instant now);

    boolean casMarkChannelDeductSucceeded(long orderId, Instant updatedAt);

    boolean forceMarkChannelDeductPending(long orderId, Instant updatedAt);

    boolean markRedisSynced(long orderId, Instant updatedAt);

    boolean updateRefundStatus(long orderId, RefundStatus refundStatus, Instant updatedAt);

    boolean touchUpdatedAt(long orderId, Instant updatedAt);

    default List<SeckillOrder> findExpiredPendingOrders(Instant now, int limit) {
        return findExpiredPendingOrders(now, null, 0, limit);
    }

    List<SeckillOrder> findExpiredPendingOrders(Instant cutoff, Instant afterExpiry, long afterOrderId, int limit);

    default long countExpiredPendingOrders(Instant cutoff) {
        return findExpiredPendingOrders(cutoff, null, 0L, 10_000).size();
    }

    List<SeckillOrder> findPendingPaymentCreateForCompensate(Instant updatedBefore, int limit);

    default List<SeckillOrder> findPendingPaymentCreateForCompensate(
            Instant updatedBefore, Instant afterUpdatedAt, long afterOrderId, int limit) {
        return afterUpdatedAt == null ? findPendingPaymentCreateForCompensate(updatedBefore, limit) : List.of();
    }

    default long countPendingPaymentCreateForCompensate(Instant updatedBefore) {
        return findPendingPaymentCreateForCompensate(updatedBefore, 10_000).size();
    }

    List<SeckillOrder> findPendingChannelDeductForCompensate(Instant updatedBefore, int limit);

    default List<SeckillOrder> findPendingChannelDeductForCompensate(
            Instant updatedBefore, Instant afterUpdatedAt, long afterOrderId, int limit) {
        return afterUpdatedAt == null ? findPendingChannelDeductForCompensate(updatedBefore, limit) : List.of();
    }

    default long countPendingChannelDeductForCompensate(Instant updatedBefore) {
        return findPendingChannelDeductForCompensate(updatedBefore, 10_000).size();
    }

    List<SeckillOrder> findUnsyncedCanceledForCompensate(Instant updatedBefore, int limit);

    default List<SeckillOrder> findUnsyncedCanceledForCompensate(
            Instant updatedBefore, Instant afterUpdatedAt, long afterOrderId, int limit) {
        return afterUpdatedAt == null ? findUnsyncedCanceledForCompensate(updatedBefore, limit) : List.of();
    }

    default long countUnsyncedCanceledForCompensate(Instant updatedBefore) {
        return findUnsyncedCanceledForCompensate(updatedBefore, 10_000).size();
    }

    List<SeckillOrder> findCanceledWithPaymentBetween(Instant from, Instant to, int limit);

    default List<SeckillOrder> findCanceledWithPaymentBetween(
            Instant from, Instant to, Instant afterCanceledAt, long afterOrderId, int limit) {
        return afterCanceledAt == null ? findCanceledWithPaymentBetween(from, to, limit) : List.of();
    }

    List<SeckillOrder> findPaidWithNoneChannelDeduct(int limit);

    default List<SeckillOrder> findPaidWithNoneChannelDeduct(long afterOrderId, int limit) {
        return afterOrderId == 0L ? findPaidWithNoneChannelDeduct(limit) : List.of();
    }

    /** Local side of a payment ledger reconciliation, optionally scoped to one campaign. */
    List<SeckillOrder> findPaidBetween(Long campaignId, Instant start, Instant end);

    default List<SeckillOrder> findPaidBetween(
            Long campaignId, Instant start, Instant end, Instant afterPaidAt, long afterOrderId, int limit) {
        return afterPaidAt == null ? findPaidBetween(campaignId, start, end) : List.of();
    }

    List<SeckillOrder> findByCampaignId(long campaignId);

    List<SeckillOrder> findByCampaignAndSku(long campaignId, String skuId);

    /**
     * Returns all active orders ({@code active_key = 0}, i.e., {@code PENDING_PAYMENT} or {@code PAID})
     * for one campaign SKU (at most 100 rows per BR-5), used for Redis cold recovery and sold-out dedup fallback.
     */
    default List<SeckillOrder> findActiveByCampaignAndSku(long campaignId, String skuId) {
        return findByCampaignAndSku(campaignId, skuId).stream()
                .filter(SeckillOrder::isActive)
                .toList();
    }

    long countByCampaignSkuAndStatus(long campaignId, String skuId, OrderStatus status);

    long countByCampaignSkuAndChannelDeductStatus(long campaignId, String skuId, ChannelDeductStatus status);
}
