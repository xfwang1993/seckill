package com.xfwang1993.seckill.application.order;

import com.xfwang1993.seckill.application.port.CampaignCachePort;
import com.xfwang1993.seckill.application.port.OrderAsyncEventPort;
import com.xfwang1993.seckill.application.port.QuotaReservationPort;
import com.xfwang1993.seckill.application.port.TransactionTemplatePort;
import com.xfwang1993.seckill.application.port.UserRateLimitPort;
import com.xfwang1993.seckill.domain.audit.AuditEvent;
import com.xfwang1993.seckill.domain.audit.AuditEventRepository;
import com.xfwang1993.seckill.domain.audit.AuditEventType;
import com.xfwang1993.seckill.domain.campaign.CampaignRepository;
import com.xfwang1993.seckill.domain.campaign.CampaignSku;
import com.xfwang1993.seckill.domain.order.CancelReason;
import com.xfwang1993.seckill.domain.order.OrderStatus;
import com.xfwang1993.seckill.domain.order.SeckillOrder;
import com.xfwang1993.seckill.domain.order.SeckillOrderRepository;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.BusinessKey;
import com.xfwang1993.seckill.domain.shared.DomainException;
import com.xfwang1993.seckill.domain.shared.IdGenerator;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

/**
 * Shared atomic order cancellation use case & transaction service (US10, US11, US12, FR-12, FR-13, AC-10, AC-12).
 *
 * <p>Executes DB CAS {@code PENDING_PAYMENT -> CANCELED} + local stock restore (+1) + {@code active_key = order_id}
 * + {@code redis_synced = 0} inside one local ACID transaction, then restores Redis stock & releases {@code seckill:bk}
 * after commit. Strictly NEVER calls external inventory increase (FR-13.5).
 */
public final class CancelOrderUseCase {

    private static final Duration REDIS_SYNC_RETRY_DELAY = Duration.ofSeconds(5);

    private final SeckillOrderRepository orderRepository;
    private final CampaignRepository campaignRepository;
    private final AuditEventRepository auditEventRepository;
    private final QuotaReservationPort quotaReservationPort;
    private final UserRateLimitPort userRateLimitPort;
    private final CampaignCachePort campaignCachePort;
    private final OrderAsyncEventPort orderAsyncEventPort;
    private final TransactionTemplatePort transactionTemplate;
    private final IdGenerator idGenerator;
    private final Clock clock;

    public CancelOrderUseCase(
            SeckillOrderRepository orderRepository,
            CampaignRepository campaignRepository,
            AuditEventRepository auditEventRepository,
            QuotaReservationPort quotaReservationPort,
            UserRateLimitPort userRateLimitPort,
            CampaignCachePort campaignCachePort,
            OrderAsyncEventPort orderAsyncEventPort,
            TransactionTemplatePort transactionTemplate,
            IdGenerator idGenerator,
            Clock clock) {
        this.orderRepository = Objects.requireNonNull(orderRepository);
        this.campaignRepository = Objects.requireNonNull(campaignRepository);
        this.auditEventRepository = Objects.requireNonNull(auditEventRepository);
        this.quotaReservationPort = Objects.requireNonNull(quotaReservationPort);
        this.userRateLimitPort = Objects.requireNonNull(userRateLimitPort);
        this.campaignCachePort = Objects.requireNonNull(campaignCachePort);
        this.orderAsyncEventPort = Objects.requireNonNull(orderAsyncEventPort);
        this.transactionTemplate = Objects.requireNonNull(transactionTemplate);
        this.idGenerator = Objects.requireNonNull(idGenerator);
        this.clock = Objects.requireNonNull(clock);
    }

    public SeckillOrder cancelByUser(String userId, long orderId) {
        if (userId == null || userId.isBlank()) {
            throw new DomainException(BusinessErrorCode.UNAUTHENTICATED);
        }
        if (orderId <= 0) {
            throw DomainException.invalidParameter("orderId", "订单 ID 必须为正整数");
        }
        SeckillOrder existing = orderRepository.findById(orderId)
                .orElseThrow(() -> new DomainException(BusinessErrorCode.ORDER_NOT_FOUND));
        existing.requireOwnedBy(userId);
        if (existing.status() != OrderStatus.PENDING_PAYMENT) {
            throw DomainException.invalidState("仅待支付订单允许取消", existing.status().name());
        }
        boolean won = executeCancelCas(orderId, CancelReason.USER_CANCEL);
        SeckillOrder latest = orderRepository.findById(orderId).orElse(existing);
        if (!won) {
            throw DomainException.invalidState("订单状态已变化，无法取消", latest.status().name());
        }
        return latest;
    }

    /**
     * Atomic CAS cancellation shared by user cancel, timeout cancel, and payment-failed callback (BR-16, AC-12).
     *
     * @return true if this call won the {@code PENDING_PAYMENT -> CANCELED} CAS transition, false otherwise
     */
    public boolean executeCancelCas(long orderId, CancelReason reason) {
        Objects.requireNonNull(reason, "reason must not be null");
        Optional<SeckillOrder> snapshotOpt = orderRepository.findById(orderId);
        if (snapshotOpt.isEmpty()) {
            return false;
        }
        return cancelPending(snapshotOpt.get(), reason);
    }

    public boolean cancelVerifiedTimeout(SeckillOrder verified) {
        return cancelPending(verified, CancelReason.TIMEOUT);
    }

    private boolean cancelPending(SeckillOrder snapshot, CancelReason reason) {
        long orderId = snapshot.orderId();
        if (snapshot.status() != OrderStatus.PENDING_PAYMENT) {
            return false;
        }

        Instant now = clock.instant();
        boolean won = transactionTemplate.executeInTransaction(() -> {
            boolean transitioned = reason == CancelReason.TIMEOUT
                    ? orderRepository.casCancelVerifiedTimeout(orderId, snapshot.version(), now)
                    : orderRepository.casTransitionToCanceled(orderId, reason, now, now);
            if (!transitioned) {
                return false;
            }
            if (!campaignRepository.restoreOneStock(snapshot.campaignId(), snapshot.skuId())) {
                throw new IllegalStateException("Canceled order has no pending stock to restore");
            }
            transactionTemplate.registerAfterCommit(() -> {
                emitCancelAudits(snapshot, reason, now);
                boolean synced = false;
                try {
                    synced = syncCanceledOrderToRedis(orderId);
                } catch (RuntimeException ignored) {
                    // Fallback to async MQ/sparse scan below (T128).
                }
                if (!synced) {
                    try {
                        orderAsyncEventPort.publishRedisSync(orderId, snapshot.campaignId(), snapshot.skuId(), REDIS_SYNC_RETRY_DELAY);
                    } catch (RuntimeException ignored) {
                        // Sparse scan (seckill_order_async_compensate) converges redis_synced=0.
                    }
                }
            });
            return true;
        });
        return won;
    }

    /**
     * Idempotently restores Redis stock ({@code stock_restore.lua} SADD dedup) and releases {@code seckill:bk}
     * for a canceled order, then sets {@code redis_synced = 1}.
     */
    public boolean syncCanceledOrderToRedis(long orderId) {
        Optional<SeckillOrder> orderOpt = orderRepository.findById(orderId);
        if (orderOpt.isEmpty()) {
            return true;
        }
        SeckillOrder order = orderOpt.get();
        // Gap #4 live-state pruning: only sync canceled orders with redis_synced=0.
        if (order.status() != OrderStatus.CANCELED || order.redisSynced()) {
            return true;
        }
        int totalStock = campaignRepository.findSku(order.campaignId(), order.skuId())
                .map(CampaignSku::totalStock)
                .orElse(CampaignSku.MAX_TOTAL_STOCK);
        try {
            quotaReservationPort.restoreCanceledStock(order.campaignId(), order.skuId(), order.orderId(), totalStock);
            userRateLimitPort.deleteBusinessKey(new BusinessKey(order.userId(), order.campaignId(), order.skuId()), order.ticketId());
            campaignCachePort.evictStockIndicator(order.campaignId(), order.skuId());
            campaignCachePort.evictActiveBuyerIds(order.campaignId(), order.skuId());
            transactionTemplate.executeInTransactionWithoutResult(() ->
                    orderRepository.markRedisSynced(order.orderId(), clock.instant()));
            return true;
        } catch (RuntimeException ex) {
            try {
                transactionTemplate.executeInTransactionWithoutResult(() ->
                        orderRepository.touchUpdatedAt(order.orderId(), clock.instant()));
            } catch (RuntimeException ignored) {
                // T128: Never propagate auxiliary touch error out of afterCommit.
            }
            return false;
        }
    }

    private void emitCancelAudits(SeckillOrder order, CancelReason reason, Instant now) {
        AuditEventType cancelType = switch (reason) {
            case TIMEOUT -> AuditEventType.ORDER_CANCELED_TIMEOUT;
            case USER_CANCEL -> AuditEventType.ORDER_CANCELED_USER;
            case PAYMENT_FAILED -> AuditEventType.ORDER_CANCELED_PAY_FAILED;
        };
        String source = switch (reason) {
            case TIMEOUT -> "TIMEOUT_VERIFY";
            case USER_CANCEL -> "USER_CANCEL";
            case PAYMENT_FAILED -> "PAYMENT_CALLBACK";
        };
        AuditEvent cancelEvent = new AuditEvent(
                idGenerator.nextId(), order.campaignId(), order.skuId(), order.orderId(), order.userId(),
                cancelType, 0, Long.toString(order.orderId()), reason.name(), source, now
        );
        AuditEvent restoreEvent = new AuditEvent(
                idGenerator.nextId(), order.campaignId(), order.skuId(), order.orderId(), order.userId(),
                AuditEventType.STOCK_RESTORE, +1, Long.toString(order.orderId()), reason.name(), source, now
        );
        publishOrSaveAuditSafely(cancelEvent);
        publishOrSaveAuditSafely(restoreEvent);
    }

    private void publishOrSaveAuditSafely(AuditEvent event) {
        try {
            try {
                orderAsyncEventPort.publishAuditEvent(event);
            } catch (RuntimeException mqEx) {
                auditEventRepository.saveIgnore(event);
            }
        } catch (RuntimeException ignored) {
            // T128: Post-commit audit failure must never skip Redis restore or fail committed cancel; T103 backfills.
        }
    }
}
