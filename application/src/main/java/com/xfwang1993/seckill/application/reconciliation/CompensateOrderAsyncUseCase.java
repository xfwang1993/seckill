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
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * Unified sparse-index async compensation use case sealing all 4 RocketMQ self-produce/self-consume gaps
 * with fair keyset pagination, MQ fast-circuit fallback, and bounded concurrent direct draining
 * (US14, T081, T102, F6, NFR-9, NFR-14).
 *
 * <p>Uses {@code updated_at < NOW() - 10s} strictly as scan cooldown; evaluates &gt;60s NFR-14 sustained-failure
 * alerts strictly against immutable timestamps: {@code paidAt} (channel deduct), {@code createdAt} (payment create),
 * and {@code canceledAt} (Redis sync).
 */
public final class CompensateOrderAsyncUseCase {

    private static final Duration SCAN_COOLDOWN = Duration.ofSeconds(10);
    private static final Duration SUSTAINED_FAILURE_THRESHOLD = Duration.ofSeconds(60);
    private static final Duration MAX_SWEEP_BUDGET = Duration.ofSeconds(30);
    private static final int DEFAULT_BATCH_SIZE = 200;
    private static final int MAX_PAGES_PER_CATEGORY = 50;
    private static final int MAX_DIRECT_CONCURRENCY = 16;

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
        long deadlineNanos = System.nanoTime() + MAX_SWEEP_BUDGET.toNanos();
        AtomicBoolean mqHealthy = new AtomicBoolean(preferMq);

        try (ExecutorService workers = Executors.newFixedThreadPool(MAX_DIRECT_CONCURRENCY,
                Thread.ofVirtual().name("async-compensate-", 0).factory())) {
            int payCount = compensatePendingPayments(now, cooldownCutoff, mqHealthy, deadlineNanos, workers);
            int deductCount = compensatePendingChannelDeducts(now, cooldownCutoff, mqHealthy, deadlineNanos, workers);
            int redisCount = compensateUnsyncedRedisCancels(now, cooldownCutoff, mqHealthy, deadlineNanos, workers);
            return new CompensationSummary(payCount, deductCount, redisCount);
        }
    }

    private int compensatePendingPayments(
            Instant now, Instant cooldownCutoff, AtomicBoolean mqHealthy, long deadlineNanos, ExecutorService workers) {
        metricsPort.updateBacklogGauge("payment_create",
                orderRepository.countPendingPaymentCreateForCompensate(cooldownCutoff));
        return drainPages(
                (afterUpdated, afterId) -> orderRepository.findPendingPaymentCreateForCompensate(
                        cooldownCutoff, afterUpdated, afterId, DEFAULT_BATCH_SIZE),
                order -> {
                    if (!Duration.between(order.createdAt(), now).minus(SUSTAINED_FAILURE_THRESHOLD).isNegative()) {
                        metricsPort.recordReconciliationDiff(
                                ReconciliationDomain.PAYMENT.name().toLowerCase(),
                                DiffType.P6_PAYMENT_CREATE_AMBIGUOUS.name(),
                                DiffSeverity.P1.name());
                    }
                    if (mqHealthy.get()) {
                        try {
                            orderAsyncEventPort.publishPaymentCreate(order.orderId(), Duration.ZERO);
                            orderRepository.touchUpdatedAt(order.orderId(), now);
                            return;
                        } catch (RuntimeException ex) {
                            // Short-circuit MQ for rest of sweep instead of burning 200x timeouts (T102).
                            mqHealthy.set(false);
                        }
                    }
                    getOrCreatePaymentUseCase.compensateAsync(order.orderId());
                },
                mqHealthy, deadlineNanos, workers);
    }

    private int compensatePendingChannelDeducts(
            Instant now, Instant cooldownCutoff, AtomicBoolean mqHealthy, long deadlineNanos, ExecutorService workers) {
        metricsPort.updateBacklogGauge("channel_deduct",
                orderRepository.countPendingChannelDeductForCompensate(cooldownCutoff));
        return drainPages(
                (afterUpdated, afterId) -> orderRepository.findPendingChannelDeductForCompensate(
                        cooldownCutoff, afterUpdated, afterId, DEFAULT_BATCH_SIZE),
                order -> {
                    Instant anchor = order.paidAt() != null ? order.paidAt() : order.createdAt();
                    if (!Duration.between(anchor, now).minus(SUSTAINED_FAILURE_THRESHOLD).isNegative()) {
                        metricsPort.recordReconciliationDiff(
                                ReconciliationDomain.EXTERNAL_INVENTORY.name().toLowerCase(),
                                DiffType.I1_MISSING_EXTERNAL_DEDUCT.name(),
                                DiffSeverity.P1.name());
                    }
                    if (mqHealthy.get()) {
                        try {
                            orderAsyncEventPort.publishChannelDeduct(
                                    order.orderId(), order.campaignId(), order.skuId(), anchor, Duration.ZERO);
                            orderRepository.touchUpdatedAt(order.orderId(), now);
                            return;
                        } catch (RuntimeException ex) {
                            mqHealthy.set(false);
                        }
                    }
                    deductChannelInventoryUseCase.executeForOrder(order.orderId());
                },
                mqHealthy, deadlineNanos, workers);
    }

    private int compensateUnsyncedRedisCancels(
            Instant now, Instant cooldownCutoff, AtomicBoolean mqHealthy, long deadlineNanos, ExecutorService workers) {
        metricsPort.updateBacklogGauge("redis_sync",
                orderRepository.countUnsyncedCanceledForCompensate(cooldownCutoff));
        return drainPages(
                (afterUpdated, afterId) -> orderRepository.findUnsyncedCanceledForCompensate(
                        cooldownCutoff, afterUpdated, afterId, DEFAULT_BATCH_SIZE),
                order -> {
                    Instant anchor = order.canceledAt() != null ? order.canceledAt() : order.createdAt();
                    if (!Duration.between(anchor, now).minus(SUSTAINED_FAILURE_THRESHOLD).isNegative()) {
                        metricsPort.recordReconciliationDiff(
                                ReconciliationDomain.INTERNAL.name().toLowerCase(),
                                DiffType.INTERNAL_STOCK_DRIFT.name(),
                                DiffSeverity.P1.name());
                    }
                    if (mqHealthy.get()) {
                        try {
                            orderAsyncEventPort.publishRedisSync(order.orderId(), order.campaignId(), order.skuId(), Duration.ZERO);
                            orderRepository.touchUpdatedAt(order.orderId(), now);
                            return;
                        } catch (RuntimeException ex) {
                            mqHealthy.set(false);
                        }
                    }
                    cancelOrderUseCase.syncCanceledOrderToRedis(order.orderId());
                },
                mqHealthy, deadlineNanos, workers);
    }

    @FunctionalInterface
    private interface PageFetcher {
        List<SeckillOrder> fetch(Instant afterUpdatedAt, long afterOrderId);
    }

    private int drainPages(
            PageFetcher fetcher,
            Consumer<SeckillOrder> action,
            AtomicBoolean mqHealthy,
            long deadlineNanos,
            ExecutorService workers) {
        Instant afterUpdatedAt = null;
        long afterOrderId = 0L;
        int totalProcessed = 0;

        for (int pageIndex = 0; pageIndex < MAX_PAGES_PER_CATEGORY; pageIndex++) {
            if (pageIndex > 0 && System.nanoTime() >= deadlineNanos) {
                break;
            }
            List<SeckillOrder> page = fetcher.fetch(afterUpdatedAt, afterOrderId);
            if (page.isEmpty()) {
                break;
            }
            if (!mqHealthy.get() && page.size() > 1) {
                // Bounded concurrent direct draining when MQ is down (T102).
                List<CompletableFuture<Void>> futures = new ArrayList<>(page.size());
                for (SeckillOrder order : page) {
                    futures.add(CompletableFuture.runAsync(() -> runSafely(action, order), workers));
                }
                for (CompletableFuture<Void> f : futures) {
                    f.join();
                }
            } else {
                for (SeckillOrder order : page) {
                    runSafely(action, order);
                }
            }
            totalProcessed += page.size();
            if (page.size() < DEFAULT_BATCH_SIZE) {
                break;
            }
            SeckillOrder last = page.getLast();
            afterUpdatedAt = last.updatedAt();
            afterOrderId = last.orderId();
        }
        return totalProcessed;
    }

    private static void runSafely(Consumer<SeckillOrder> action, SeckillOrder order) {
        try {
            action.accept(order);
        } catch (RuntimeException ignored) {
            // Isolate per-order exceptions so remaining backlog orders keep draining.
        }
    }
}
