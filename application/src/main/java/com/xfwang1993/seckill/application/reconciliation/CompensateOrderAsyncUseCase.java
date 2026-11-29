package com.xfwang1993.seckill.application.reconciliation;

import com.xfwang1993.seckill.application.order.CancelOrderUseCase;
import com.xfwang1993.seckill.application.order.DeductChannelInventoryUseCase;
import com.xfwang1993.seckill.application.order.GetOrCreatePaymentUseCase;
import com.xfwang1993.seckill.application.port.OrderAsyncEventPort;
import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.domain.order.SeckillOrder;
import com.xfwang1993.seckill.domain.order.SeckillOrderRepository;
import com.xfwang1993.seckill.domain.reconciliation.DiffSeverity;
import com.xfwang1993.seckill.domain.reconciliation.DiffType;
import com.xfwang1993.seckill.domain.reconciliation.ReconciliationDomain;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Unified sparse-index async compensation use case sealing all 4 RocketMQ self-produce/self-consume gaps
 * (US14, T081, F6, NFR-9, NFR-14).
 *
 * <p>Uses {@code updated_at < NOW() - 10s} strictly as scan cooldown; evaluates &gt;60s NFR-14 sustained-failure
 * alerts strictly against immutable timestamps: {@code paidAt} (channel deduct), {@code createdAt} (payment create),
 * and {@code canceledAt} (Redis sync). Falls back to direct RPC/Redis invocation when MQ is unavailable.
 */
public final class CompensateOrderAsyncUseCase {

    private static final Duration SCAN_COOLDOWN = Duration.ofSeconds(10);
    private static final Duration SUSTAINED_FAILURE_THRESHOLD = Duration.ofSeconds(60);
    private static final int DEFAULT_BATCH_SIZE = 200;

    private final SeckillOrderRepository orderRepository;
    private final OrderAsyncEventPort orderAsyncEventPort;
    private final GetOrCreatePaymentUseCase getOrCreatePaymentUseCase;
    private final DeductChannelInventoryUseCase deductChannelInventoryUseCase;
    private final CancelOrderUseCase cancelOrderUseCase;
    private final PurchaseMetricsPort metricsPort;
    private final Clock clock;

    public CompensateOrderAsyncUseCase(
            SeckillOrderRepository orderRepository,
            OrderAsyncEventPort orderAsyncEventPort,
            GetOrCreatePaymentUseCase getOrCreatePaymentUseCase,
            DeductChannelInventoryUseCase deductChannelInventoryUseCase,
            CancelOrderUseCase cancelOrderUseCase,
            PurchaseMetricsPort metricsPort,
            Clock clock) {
        this.orderRepository = Objects.requireNonNull(orderRepository);
        this.orderAsyncEventPort = Objects.requireNonNull(orderAsyncEventPort);
        this.getOrCreatePaymentUseCase = Objects.requireNonNull(getOrCreatePaymentUseCase);
        this.deductChannelInventoryUseCase = Objects.requireNonNull(deductChannelInventoryUseCase);
        this.cancelOrderUseCase = Objects.requireNonNull(cancelOrderUseCase);
        this.metricsPort = Objects.requireNonNull(metricsPort);
        this.clock = Objects.requireNonNull(clock);
    }

    public record CompensationSummary(int paymentCompensated, int channelDeductCompensated, int redisSyncCompensated) {
    }

    public CompensationSummary execute(boolean preferMq) {
        Instant now = clock.instant();
        Instant cooldownCutoff = now.minus(SCAN_COOLDOWN);

        int payCount = compensatePendingPayments(now, cooldownCutoff, preferMq);
        int deductCount = compensatePendingChannelDeducts(now, cooldownCutoff, preferMq);
        int redisCount = compensateUnsyncedRedisCancels(now, cooldownCutoff, preferMq);

        return new CompensationSummary(payCount, deductCount, redisCount);
    }

    private int compensatePendingPayments(Instant now, Instant cooldownCutoff, boolean preferMq) {
        List<SeckillOrder> pending = orderRepository.findPendingPaymentCreateForCompensate(cooldownCutoff, DEFAULT_BATCH_SIZE);
        metricsPort.updateBacklogGauge("payment_create", pending.size());
        int count = 0;
        for (SeckillOrder order : pending) {
            // F6: Anchor >60s sustained failure on immutable createdAt.
            if (!Duration.between(order.createdAt(), now).minus(SUSTAINED_FAILURE_THRESHOLD).isNegative()) {
                metricsPort.recordReconciliationDiff(
                        ReconciliationDomain.PAYMENT.name().toLowerCase(),
                        DiffType.P6_PAYMENT_CREATE_AMBIGUOUS.name(),
                        DiffSeverity.P1.name()
                );
            }
            if (preferMq) {
                try {
                    orderAsyncEventPort.publishPaymentCreate(order.orderId(), Duration.ZERO);
                    orderRepository.touchUpdatedAt(order.orderId(), now);
                    count++;
                    continue;
                } catch (RuntimeException ignored) {
                    // MQ down -> fall through to direct compensation!
                }
            }
            getOrCreatePaymentUseCase.compensateAsync(order.orderId());
            count++;
        }
        return count;
    }

    private int compensatePendingChannelDeducts(Instant now, Instant cooldownCutoff, boolean preferMq) {
        List<SeckillOrder> pending = orderRepository.findPendingChannelDeductForCompensate(cooldownCutoff, DEFAULT_BATCH_SIZE);
        metricsPort.updateBacklogGauge("channel_deduct", pending.size());
        int count = 0;
        for (SeckillOrder order : pending) {
            // F6: Anchor >60s sustained failure on immutable paidAt.
            Instant anchor = order.paidAt() != null ? order.paidAt() : order.createdAt();
            if (!Duration.between(anchor, now).minus(SUSTAINED_FAILURE_THRESHOLD).isNegative()) {
                metricsPort.recordReconciliationDiff(
                        ReconciliationDomain.EXTERNAL_INVENTORY.name().toLowerCase(),
                        DiffType.I1_MISSING_EXTERNAL_DEDUCT.name(),
                        DiffSeverity.P1.name()
                );
            }
            if (preferMq) {
                try {
                    orderAsyncEventPort.publishChannelDeduct(
                            order.orderId(), order.campaignId(), order.skuId(), anchor, Duration.ZERO);
                    orderRepository.touchUpdatedAt(order.orderId(), now);
                    count++;
                    continue;
                } catch (RuntimeException ignored) {
                    // MQ down -> fall through to direct external inventory deduction!
                }
            }
            deductChannelInventoryUseCase.executeForOrder(order.orderId());
            count++;
        }
        return count;
    }

    private int compensateUnsyncedRedisCancels(Instant now, Instant cooldownCutoff, boolean preferMq) {
        List<SeckillOrder> unsynced = orderRepository.findUnsyncedCanceledForCompensate(cooldownCutoff, DEFAULT_BATCH_SIZE);
        metricsPort.updateBacklogGauge("redis_sync", unsynced.size());
        int count = 0;
        for (SeckillOrder order : unsynced) {
            // F6: Anchor >60s sustained failure on immutable canceledAt.
            Instant anchor = order.canceledAt() != null ? order.canceledAt() : order.createdAt();
            if (!Duration.between(anchor, now).minus(SUSTAINED_FAILURE_THRESHOLD).isNegative()) {
                metricsPort.recordReconciliationDiff(
                        ReconciliationDomain.INTERNAL.name().toLowerCase(),
                        DiffType.INTERNAL_STOCK_DRIFT.name(),
                        DiffSeverity.P1.name()
                );
            }
            if (preferMq) {
                try {
                    orderAsyncEventPort.publishRedisSync(order.orderId(), order.campaignId(), order.skuId(), Duration.ZERO);
                    orderRepository.touchUpdatedAt(order.orderId(), now);
                    count++;
                    continue;
                } catch (RuntimeException ignored) {
                    // MQ down -> fall through to direct Redis stock_restore.lua sync!
                }
            }
            cancelOrderUseCase.syncCanceledOrderToRedis(order.orderId());
            count++;
        }
        return count;
    }
}
