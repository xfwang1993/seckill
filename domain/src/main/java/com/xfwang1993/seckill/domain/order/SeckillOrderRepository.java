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
     * Atomic CAS {@code PENDING_PAYMENT -> PAID} setting {@code channel_deduct_status = 'PENDING'}.
     */
    boolean casTransitionToPaid(long orderId, String paymentId, Instant paidAt, BigDecimal paidAmount, Instant updatedAt);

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

    List<SeckillOrder> findPendingPaymentCreateForCompensate(Instant updatedBefore, int limit);

    List<SeckillOrder> findPendingChannelDeductForCompensate(Instant updatedBefore, int limit);

    List<SeckillOrder> findUnsyncedCanceledForCompensate(Instant updatedBefore, int limit);

    List<SeckillOrder> findCanceledWithPaymentBetween(Instant from, Instant to, int limit);

    List<SeckillOrder> findPaidWithNoneChannelDeduct(int limit);

    /** Local side of a payment ledger reconciliation, optionally scoped to one campaign. */
    List<SeckillOrder> findPaidBetween(Long campaignId, Instant start, Instant end);

    List<SeckillOrder> findByCampaignId(long campaignId);

    List<SeckillOrder> findByCampaignAndSku(long campaignId, String skuId);

    long countByCampaignSkuAndStatus(long campaignId, String skuId, OrderStatus status);

    long countByCampaignSkuAndChannelDeductStatus(long campaignId, String skuId, ChannelDeductStatus status);
}
