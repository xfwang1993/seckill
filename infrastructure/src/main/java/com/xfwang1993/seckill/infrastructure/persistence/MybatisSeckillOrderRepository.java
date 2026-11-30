package com.xfwang1993.seckill.infrastructure.persistence;

import com.xfwang1993.seckill.domain.order.CancelReason;
import com.xfwang1993.seckill.domain.order.ChannelDeductStatus;
import com.xfwang1993.seckill.domain.order.OrderStatus;
import com.xfwang1993.seckill.domain.order.PaymentSyncState;
import com.xfwang1993.seckill.domain.order.RefundStatus;
import com.xfwang1993.seckill.domain.order.SeckillOrder;
import com.xfwang1993.seckill.domain.order.SeckillOrderRepository;
import com.xfwang1993.seckill.domain.shared.Money;
import com.xfwang1993.seckill.infrastructure.persistence.mapper.SeckillOrderMapper;
import com.xfwang1993.seckill.infrastructure.persistence.po.SeckillPos;
import org.springframework.dao.DuplicateKeyException;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * MyBatis-Plus {@link SeckillOrderRepository} handling {@code uk_order_ticket_id} / {@code uk_active_biz_key},
 * CAS transitions, and sparse async index scans (T033).
 */
public final class MybatisSeckillOrderRepository implements SeckillOrderRepository {

    private final SeckillOrderMapper mapper;

    public MybatisSeckillOrderRepository(SeckillOrderMapper mapper) {
        this.mapper = Objects.requireNonNull(mapper);
    }

    @Override
    public InsertResult insert(SeckillOrder order) {
        try {
            mapper.insert(toPo(order));
            return InsertResult.INSERTED;
        } catch (DuplicateKeyException ex) {
            // MyBatis also includes the INSERT SQL in its message. Only inspect the driver's key name.
            String message = String.valueOf(ex.getMostSpecificCause().getMessage());
            if (message.contains("uk_order_ticket_id")) {
                return InsertResult.DUPLICATE_TICKET;
            }
            if (message.contains("uk_active_biz_key")) {
                return InsertResult.DUPLICATE_ACTIVE_BIZ_KEY;
            }
            throw ex;
        }
    }

    @Override
    public Optional<SeckillOrder> findById(long orderId) {
        SeckillPos.SeckillOrderPo po = mapper.selectById(orderId);
        return po == null ? Optional.empty() : Optional.of(toDomain(po));
    }

    @Override
    public Optional<SeckillOrder> findByTicketId(long ticketId) {
        SeckillPos.SeckillOrderPo po = mapper.selectByTicketId(ticketId);
        return po == null ? Optional.empty() : Optional.of(toDomain(po));
    }

    @Override
    public Optional<SeckillOrder> findActiveByBusinessKey(String userId, long campaignId, String skuId) {
        SeckillPos.SeckillOrderPo po = mapper.selectActiveByBizKey(userId, campaignId, skuId);
        return po == null ? Optional.empty() : Optional.of(toDomain(po));
    }

    @Override
    public Optional<SeckillOrder> findByPaymentId(String paymentId) {
        SeckillPos.SeckillOrderPo po = mapper.selectByPaymentId(paymentId);
        return po == null ? Optional.empty() : Optional.of(toDomain(po));
    }

    @Override
    public List<SeckillOrder> findPageByUserId(String userId, long offset, int limit) {
        return mapper.selectPageByUserId(userId, offset, limit).stream().map(MybatisSeckillOrderRepository::toDomain).toList();
    }

    @Override
    public long countByUserId(String userId) {
        return mapper.countByUserId(userId);
    }

    @Override
    public boolean markPaymentCreated(long orderId, String paymentId, Instant paymentCreatedAt, Instant payExpireTime, Instant updatedAt) {
        return mapper.markPaymentCreated(orderId, paymentId, paymentCreatedAt, payExpireTime, updatedAt) == 1;
    }

    @Override
    public boolean markPaymentRpcAmbiguous(long orderId, Instant updatedAt) {
        return mapper.markPaymentRpcAmbiguous(orderId, updatedAt) == 1;
    }

    @Override
    public boolean markPaymentSyncAbandoned(long orderId, Instant updatedAt) {
        return mapper.markPaymentSyncAbandoned(orderId, updatedAt) == 1;
    }

    @Override
    public boolean casTransitionToPaid(
            long orderId,
            String paymentId,
            Instant paidAt,
            Instant paidEventTime,
            BigDecimal paidAmount,
            Instant updatedAt) {
        return mapper.casTransitionToPaid(orderId, paymentId, paidAt, paidEventTime, paidAmount, updatedAt) == 1;
    }

    @Override
    public boolean casTransitionToCanceled(long orderId, CancelReason reason, Instant canceledAt, Instant updatedAt) {
        return mapper.casTransitionToCanceled(orderId, reason.name(), canceledAt, null, updatedAt) == 1;
    }

    @Override
    public boolean casCancelVerifiedTimeout(long orderId, long verifiedVersion, Instant now) {
        return mapper.casTransitionToCanceled(orderId, CancelReason.TIMEOUT.name(), now, verifiedVersion, now) == 1;
    }

    @Override
    public boolean casMarkChannelDeductSucceeded(long orderId, Instant updatedAt) {
        return mapper.casMarkChannelDeductSucceeded(orderId, updatedAt) == 1;
    }

    @Override
    public boolean forceMarkChannelDeductPending(long orderId, Instant updatedAt) {
        return mapper.forceMarkChannelDeductPending(orderId, updatedAt) == 1;
    }

    @Override
    public boolean markRedisSynced(long orderId, Instant updatedAt) {
        return mapper.markRedisSynced(orderId, updatedAt) == 1;
    }

    @Override
    public boolean updateRefundStatus(long orderId, RefundStatus refundStatus, Instant updatedAt) {
        return mapper.updateRefundStatus(orderId, refundStatus.name(), updatedAt) == 1;
    }

    @Override
    public boolean touchUpdatedAt(long orderId, Instant updatedAt) {
        return mapper.touchUpdatedAt(orderId, updatedAt) == 1;
    }

    @Override
    public List<SeckillOrder> findExpiredPendingOrders(Instant cutoff, Instant afterExpiry, long afterOrderId, int limit) {
        return mapper.selectExpiredPending(cutoff, afterExpiry, afterOrderId, limit).stream().map(MybatisSeckillOrderRepository::toDomain).toList();
    }

    @Override
    public long countExpiredPendingOrders(Instant cutoff) {
        return mapper.countExpiredPending(cutoff);
    }

    @Override
    public List<SeckillOrder> findPendingPaymentCreateForCompensate(Instant updatedBefore, int limit) {
        return mapper.selectPendingPaymentSync(updatedBefore, limit).stream().map(MybatisSeckillOrderRepository::toDomain).toList();
    }

    @Override
    public List<SeckillOrder> findPendingPaymentCreateForCompensate(
            Instant updatedBefore, Instant afterUpdatedAt, long afterOrderId, int limit) {
        return mapper.selectPendingPaymentSyncPaged(updatedBefore, afterUpdatedAt, afterOrderId, limit)
                .stream().map(MybatisSeckillOrderRepository::toDomain).toList();
    }

    @Override
    public long countPendingPaymentCreateForCompensate(Instant updatedBefore) {
        return mapper.countPendingPaymentSync(updatedBefore);
    }

    @Override
    public List<SeckillOrder> findPendingChannelDeductForCompensate(Instant updatedBefore, int limit) {
        return mapper.selectPendingChannelDeduct(updatedBefore, limit).stream().map(MybatisSeckillOrderRepository::toDomain).toList();
    }

    @Override
    public List<SeckillOrder> findPendingChannelDeductForCompensate(
            Instant updatedBefore, Instant afterUpdatedAt, long afterOrderId, int limit) {
        return mapper.selectPendingChannelDeductPaged(updatedBefore, afterUpdatedAt, afterOrderId, limit)
                .stream().map(MybatisSeckillOrderRepository::toDomain).toList();
    }

    @Override
    public long countPendingChannelDeductForCompensate(Instant updatedBefore) {
        return mapper.countPendingChannelDeduct(updatedBefore);
    }

    @Override
    public List<SeckillOrder> findUnsyncedCanceledForCompensate(Instant updatedBefore, int limit) {
        return mapper.selectUnsyncedCanceled(updatedBefore, limit).stream().map(MybatisSeckillOrderRepository::toDomain).toList();
    }

    @Override
    public List<SeckillOrder> findUnsyncedCanceledForCompensate(
            Instant updatedBefore, Instant afterUpdatedAt, long afterOrderId, int limit) {
        return mapper.selectUnsyncedCanceledPaged(updatedBefore, afterUpdatedAt, afterOrderId, limit)
                .stream().map(MybatisSeckillOrderRepository::toDomain).toList();
    }

    @Override
    public long countUnsyncedCanceledForCompensate(Instant updatedBefore) {
        return mapper.countUnsyncedCanceled(updatedBefore);
    }

    @Override
    public List<SeckillOrder> findCanceledWithPaymentBetween(Instant from, Instant to, int limit) {
        return mapper.selectCanceledWithPaymentBetween(from, to, limit).stream().map(MybatisSeckillOrderRepository::toDomain).toList();
    }

    @Override
    public List<SeckillOrder> findCanceledWithPaymentBetween(
            Instant from, Instant to, Instant afterCanceledAt, long afterOrderId, int limit) {
        return mapper.selectCanceledWithPaymentBetweenPaged(from, to, afterCanceledAt, afterOrderId, limit)
                .stream().map(MybatisSeckillOrderRepository::toDomain).toList();
    }

    @Override
    public List<SeckillOrder> findPaidWithNoneChannelDeduct(int limit) {
        return mapper.selectPaidWithNoneChannelDeduct(limit).stream().map(MybatisSeckillOrderRepository::toDomain).toList();
    }

    @Override
    public List<SeckillOrder> findPaidWithNoneChannelDeduct(long afterOrderId, int limit) {
        return mapper.selectPaidWithNoneChannelDeductPaged(afterOrderId, limit)
                .stream().map(MybatisSeckillOrderRepository::toDomain).toList();
    }

    @Override
    public List<SeckillOrder> findPaidBetween(Long campaignId, Instant start, Instant end) {
        return mapper.selectPaidBetween(campaignId, start, end).stream().map(MybatisSeckillOrderRepository::toDomain).toList();
    }

    @Override
    public List<SeckillOrder> findPaidBetween(
            Long campaignId, Instant start, Instant end, Instant afterPaidAt, long afterOrderId, int limit) {
        return mapper.selectPaidBetweenPaged(campaignId, start, end, afterPaidAt, afterOrderId, limit)
                .stream().map(MybatisSeckillOrderRepository::toDomain).toList();
    }

    @Override
    public List<SeckillOrder> findByCampaignId(long campaignId) {
        return mapper.selectByCampaignId(campaignId).stream().map(MybatisSeckillOrderRepository::toDomain).toList();
    }

    @Override
    public List<SeckillOrder> findByCampaignAndSku(long campaignId, String skuId) {
        return mapper.selectByCampaignAndSku(campaignId, skuId).stream().map(MybatisSeckillOrderRepository::toDomain).toList();
    }

    @Override
    public List<SeckillOrder> findActiveByCampaignAndSku(long campaignId, String skuId) {
        return mapper.selectActiveByCampaignAndSku(campaignId, skuId).stream().map(MybatisSeckillOrderRepository::toDomain).toList();
    }

    @Override
    public long countByCampaignSkuAndStatus(long campaignId, String skuId, OrderStatus status) {
        return mapper.countByCampaignSkuAndStatus(campaignId, skuId, status.name());
    }

    @Override
    public long countByCampaignSkuAndChannelDeductStatus(long campaignId, String skuId, ChannelDeductStatus status) {
        return mapper.countByCampaignSkuAndChannelDeduct(campaignId, skuId, status.name());
    }

    private static SeckillPos.SeckillOrderPo toPo(SeckillOrder o) {
        SeckillPos.SeckillOrderPo po = new SeckillPos.SeckillOrderPo();
        po.orderId = o.orderId();
        po.ticketId = o.ticketId();
        po.userId = o.userId();
        po.campaignId = o.campaignId();
        po.skuId = o.skuId();
        po.quantity = o.quantity();
        po.activityPrice = o.activityPrice().amount();
        po.status = o.status().name();
        po.activeKey = o.activeKey();
        po.paymentId = o.paymentId();
        po.paymentCreatedAt = o.paymentCreatedAt();
        po.payExpireTime = o.payExpireTime();
        po.paidAt = o.paidAt();
        po.paidEventTime = o.paidEventTime();
        po.paidAmount = o.paidAmount();
        po.cancelReason = o.cancelReason() == null ? null : o.cancelReason().name();
        po.canceledAt = o.canceledAt();
        po.refundStatus = o.refundStatus().name();
        po.paymentSyncState = o.paymentSyncState().name();
        po.paymentRpcAmbiguous = o.paymentRpcAmbiguous();
        po.channelDeductStatus = o.channelDeductStatus().name();
        po.redisSynced = o.redisSynced();
        po.version = o.version();
        po.createdAt = o.createdAt();
        po.updatedAt = o.updatedAt();
        return po;
    }

    private static SeckillOrder toDomain(SeckillPos.SeckillOrderPo po) {
        return new SeckillOrder(
                po.orderId,
                po.ticketId,
                po.userId,
                po.campaignId,
                po.skuId,
                po.quantity,
                Money.ofUnchecked(po.activityPrice),
                OrderStatus.valueOf(po.status),
                po.activeKey,
                po.paymentId,
                po.paymentCreatedAt,
                po.payExpireTime,
                po.paidAt,
                po.paidEventTime,
                po.paidAmount,
                po.cancelReason == null ? null : CancelReason.valueOf(po.cancelReason),
                po.canceledAt,
                RefundStatus.valueOf(po.refundStatus),
                PaymentSyncState.valueOf(po.paymentSyncState),
                Boolean.TRUE.equals(po.paymentRpcAmbiguous),
                ChannelDeductStatus.valueOf(po.channelDeductStatus),
                Boolean.TRUE.equals(po.redisSynced),
                po.version == null ? 0L : po.version,
                po.createdAt,
                po.updatedAt
        );
    }
}
