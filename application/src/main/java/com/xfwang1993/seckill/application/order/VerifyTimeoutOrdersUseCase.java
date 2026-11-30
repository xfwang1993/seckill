package com.xfwang1993.seckill.application.order;

import com.xfwang1993.seckill.application.port.PaymentGatewayPort;
import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.application.port.TaskContextPropagator;
import com.xfwang1993.seckill.domain.order.SeckillOrder;
import com.xfwang1993.seckill.domain.order.SeckillOrderRepository;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;

/**
 * Timeout verification and cancellation use case enforcing mandatory payment status query prior to cancel
 * (US11, FR-11.1..11.4, AC-6 A/B/C, AC-7, AC-12).
 */
public final class VerifyTimeoutOrdersUseCase {

    public static final int DEFAULT_BATCH_SIZE = 200;
    private static final int MAX_CONCURRENT_VERIFICATIONS = 64;

    private enum Outcome { PAID, CANCELED, DEFERRED, UNCHANGED }

    private final SeckillOrderRepository orderRepository;
    private final PaymentGatewayPort paymentGatewayPort;
    private final HandlePaymentNotificationUseCase paymentNotificationUseCase;
    private final CancelOrderUseCase cancelOrderUseCase;
    private final PurchaseMetricsPort metricsPort;
    private final TaskContextPropagator contextPropagator;
    private final Clock clock;

    public VerifyTimeoutOrdersUseCase(
            SeckillOrderRepository orderRepository,
            PaymentGatewayPort paymentGatewayPort,
            HandlePaymentNotificationUseCase paymentNotificationUseCase,
            CancelOrderUseCase cancelOrderUseCase,
            PurchaseMetricsPort metricsPort,
            Clock clock) {
        this(orderRepository, paymentGatewayPort, paymentNotificationUseCase, cancelOrderUseCase,
                metricsPort, TaskContextPropagator.NOOP, clock);
    }

    public VerifyTimeoutOrdersUseCase(
            SeckillOrderRepository orderRepository,
            PaymentGatewayPort paymentGatewayPort,
            HandlePaymentNotificationUseCase paymentNotificationUseCase,
            CancelOrderUseCase cancelOrderUseCase,
            PurchaseMetricsPort metricsPort,
            TaskContextPropagator contextPropagator,
            Clock clock) {
        this.orderRepository = Objects.requireNonNull(orderRepository);
        this.paymentGatewayPort = Objects.requireNonNull(paymentGatewayPort);
        this.paymentNotificationUseCase = Objects.requireNonNull(paymentNotificationUseCase);
        this.cancelOrderUseCase = Objects.requireNonNull(cancelOrderUseCase);
        this.metricsPort = Objects.requireNonNull(metricsPort);
        this.contextPropagator = contextPropagator == null ? TaskContextPropagator.NOOP : contextPropagator;
        this.clock = Objects.requireNonNull(clock);
    }

    public record ScanSummary(int scanned, int promotedPaid, int canceledTimeout, int deferredOnError) {
    }

    public ScanSummary execute() {
        return execute(DEFAULT_BATCH_SIZE);
    }

    public ScanSummary execute(int batchSize) {
        if (batchSize < 1) throw new IllegalArgumentException("batchSize must be positive");
        Instant cutoff = clock.instant();
        Instant afterExpiry = null;
        long afterOrderId = 0;
        int scanned = 0;
        int promoted = 0;
        int canceled = 0;
        int deferred = 0;

        try (var workers = Executors.newFixedThreadPool(Math.min(batchSize, MAX_CONCURRENT_VERIFICATIONS),
                Thread.ofVirtual().name("timeout-verify-", 0).factory())) {
            while (true) {
                List<SeckillOrder> page = orderRepository.findExpiredPendingOrders(cutoff, afterExpiry, afterOrderId, batchSize);
                if (page.isEmpty()) break;
                var checks = page.stream()
                        .map(order -> CompletableFuture.supplyAsync(contextPropagator.wrap(() -> verify(order)), workers))
                        .toList();
                for (var check : checks) {
                    switch (check.join()) {
                        case PAID -> promoted++;
                        case CANCELED -> canceled++;
                        case DEFERRED -> deferred++;
                        case UNCHANGED -> { }
                    }
                }
                scanned += page.size();
                if (page.size() < batchSize) break;
                SeckillOrder last = page.getLast();
                afterExpiry = last.payExpireTime();
                afterOrderId = last.orderId();
            }
        }
        metricsPort.updateBacklogGauge("timeout_verify", deferred);
        return new ScanSummary(scanned, promoted, canceled, deferred);
    }

    private Outcome verify(SeckillOrder order) {
        try {
            String paymentId = order.paymentId();
            if (paymentId == null) {
                if (!order.paymentRpcAmbiguous()) return cancel(order);
                // The remote service recovers an ambiguous creation using the original order idempotency key.
                var recovery = paymentGatewayPort.createPayment(order.orderId(), order.userId(), order.skuId(), SeckillOrder.FIXED_QUANTITY);
                if (recovery == null || recovery.paymentId() == null || recovery.paymentId().isBlank() || recovery.createdAt() == null) {
                    return Outcome.DEFERRED;
                }
                paymentId = recovery.paymentId();
                if (recovery.alreadyExisted() && recovery.createdAt().isBefore(order.payExpireTime())) {
                    Instant expires = recovery.createdAt().plus(SeckillOrder.PAYMENT_WINDOW);
                    Instant now = clock.instant();
                    if (!orderRepository.markPaymentCreated(order.orderId(), paymentId, recovery.createdAt(), expires, now)) {
                        return Outcome.UNCHANGED;
                    }
                    order = order.withPaymentCreated(paymentId, recovery.createdAt(), now);
                }
            }
            var remote = paymentGatewayPort.queryPaymentStatus(paymentId);
            if (remote == null || remote.status() == null || remote.orderId() != order.orderId() || !paymentId.equals(remote.paymentId())) {
                return Outcome.DEFERRED;
            }
            return switch (remote.status()) {
                case PAID -> paymentNotificationUseCase.promoteFromRemotePaid(order, remote) ? Outcome.PAID : Outcome.UNCHANGED;
                case UNPAID, CLOSED, FAILED -> order.isPayExpiredAt(clock.instant()) ? cancel(order) : Outcome.UNCHANGED;
                case NOT_FOUND, UNKNOWN -> Outcome.DEFERRED;
            };
        } catch (RuntimeException ex) {
            // Each row is retried on a subsequent sweep if payment verification or its own DB transaction failed.
            return Outcome.DEFERRED;
        }
    }

    private Outcome cancel(SeckillOrder verified) {
        return cancelOrderUseCase.cancelVerifiedTimeout(verified) ? Outcome.CANCELED : Outcome.UNCHANGED;
    }
}
