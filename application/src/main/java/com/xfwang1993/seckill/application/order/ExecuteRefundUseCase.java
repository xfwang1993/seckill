package com.xfwang1993.seckill.application.order;

import com.xfwang1993.seckill.application.port.OrderAsyncEventPort;
import com.xfwang1993.seckill.application.port.PaymentGatewayPort;
import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.application.port.TransactionTemplatePort;
import com.xfwang1993.seckill.domain.audit.AuditEvent;
import com.xfwang1993.seckill.domain.audit.AuditEventRepository;
import com.xfwang1993.seckill.domain.audit.AuditEventType;
import com.xfwang1993.seckill.domain.order.RefundReason;
import com.xfwang1993.seckill.domain.order.RefundRecord;
import com.xfwang1993.seckill.domain.order.RefundRecordRepository;
import com.xfwang1993.seckill.domain.order.RefundStatus;
import com.xfwang1993.seckill.domain.order.SeckillOrder;
import com.xfwang1993.seckill.domain.order.SeckillOrderRepository;
import com.xfwang1993.seckill.domain.reconciliation.DiffSeverity;
import com.xfwang1993.seckill.domain.reconciliation.DiffType;
import com.xfwang1993.seckill.domain.reconciliation.ReconciliationDomain;
import com.xfwang1993.seckill.domain.shared.IdGenerator;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Idempotent refund execution and retry use case keyed uniquely by {@code paymentId}
 * (US12, FR-10.3, FR-15, BR-15 ③, AC-9, NFR-14, T099, T100, T127).
 */
public final class ExecuteRefundUseCase {

    private static final Duration SUSTAINED_FAILURE_ALERT_THRESHOLD = Duration.ofSeconds(60);
    private static final Duration MAX_RETRY_SWEEP_BUDGET = Duration.ofSeconds(25);
    private static final int MAX_RETRY_PAGES = 50;
    private static final int MAX_CONCURRENT_REFUNDS = 16;

    private final RefundRecordRepository refundRepository;
    private final SeckillOrderRepository orderRepository;
    private final AuditEventRepository auditEventRepository;
    private final PaymentGatewayPort paymentGatewayPort;
    private final OrderAsyncEventPort orderAsyncEventPort;
    private final TransactionTemplatePort transactionTemplate;
    private final PurchaseMetricsPort metricsPort;
    private final IdGenerator idGenerator;
    private final Clock clock;

    public ExecuteRefundUseCase(
            RefundRecordRepository refundRepository,
            SeckillOrderRepository orderRepository,
            AuditEventRepository auditEventRepository,
            PaymentGatewayPort paymentGatewayPort,
            OrderAsyncEventPort orderAsyncEventPort,
            TransactionTemplatePort transactionTemplate,
            PurchaseMetricsPort metricsPort,
            IdGenerator idGenerator,
            Clock clock) {
        this.refundRepository = Objects.requireNonNull(refundRepository);
        this.orderRepository = Objects.requireNonNull(orderRepository);
        this.auditEventRepository = Objects.requireNonNull(auditEventRepository);
        this.paymentGatewayPort = Objects.requireNonNull(paymentGatewayPort);
        this.orderAsyncEventPort = Objects.requireNonNull(orderAsyncEventPort);
        this.transactionTemplate = Objects.requireNonNull(transactionTemplate);
        this.metricsPort = Objects.requireNonNull(metricsPort);
        this.idGenerator = Objects.requireNonNull(idGenerator);
        this.clock = Objects.requireNonNull(clock);
    }

    /**
     * Inserts a {@code REFUNDING} record idempotently by {@code paymentId} and synchronously invokes
     * {@link PaymentGatewayPort#refund} outside the DB transaction.
     */
    public RefundRecord initiateAndExecute(long orderId, String paymentId, RefundReason reason) {
        return initiateAndExecute(orderId, paymentId, reason, null, null);
    }

    /**
     * Inserts a {@code REFUNDING} record idempotently by {@code paymentId} preserving per-payment
     * {@code paidAmount} and {@code paidEventTime} (T100), then invokes {@link PaymentGatewayPort#refund}
     * outside the DB transaction.
     */
    public RefundRecord initiateAndExecute(
            long orderId,
            String paymentId,
            RefundReason reason,
            BigDecimal paidAmount,
            Instant paidEventTime) {
        Instant now = clock.instant();
        RefundRecord initial = RefundRecord.createInitial(
                idGenerator.nextId(), orderId, paymentId, reason, paidAmount, paidEventTime, now);
        boolean inserted = transactionTemplate.executeInTransaction(() -> {
            if (refundRepository.insertIfAbsent(initial)) {
                RefundStatus aggregated = aggregateOrderRefundStatus(orderId, initial);
                orderRepository.updateRefundStatus(orderId, aggregated, now);
                orderRepository.findById(orderId).ifPresent(order -> transactionTemplate.registerAfterCommit(() ->
                        emitAuditSafely(order, AuditEventType.REFUND_INITIATED, paymentId, reason.name(), now)));
                return true;
            }
            return false;
        });
        if (!inserted) {
            return refundRepository.findByPaymentId(paymentId).orElseThrow();
        }
        return invokeRefundGateway(initial);
    }

    /**
     * Retries due {@code REFUNDING} records with fair keyset pagination and bounded virtual-thread concurrency
     * (scheduled every 10s by {@code seckill_refund_retry}), isolating per-record exceptions (T102, T127).
     */
    public int retryDueRefunds(int batchSize) {
        int pageSize = Math.max(1, batchSize);
        Instant now = clock.instant();
        updateBacklogSafely(refundRepository.countRefundingDue(now));
        long deadlineNanos = System.nanoTime() + MAX_RETRY_SWEEP_BUDGET.toNanos();
        Instant afterNextRetryAt = null;
        long afterRefundId = 0L;
        AtomicInteger processed = new AtomicInteger(0);

        try (var workers = Executors.newFixedThreadPool(Math.min(pageSize, MAX_CONCURRENT_REFUNDS),
                Thread.ofVirtual().name("refund-retry-", 0).factory())) {
            for (int pageIdx = 0; pageIdx < MAX_RETRY_PAGES; pageIdx++) {
                if (pageIdx > 0 && System.nanoTime() >= deadlineNanos) {
                    break;
                }
                List<RefundRecord> due = refundRepository.findRefundingDue(now, afterNextRetryAt, afterRefundId, pageSize);
                if (due.isEmpty()) {
                    break;
                }
                if (due.size() == 1) {
                    try {
                        invokeRefundGateway(due.getFirst());
                        processed.incrementAndGet();
                    } catch (RuntimeException ignored) {
                        // Isolate single-record failure (T127).
                    }
                } else {
                    List<CompletableFuture<Void>> futures = new ArrayList<>(due.size());
                    for (RefundRecord record : due) {
                        futures.add(CompletableFuture.runAsync(() -> {
                            try {
                                invokeRefundGateway(record);
                                processed.incrementAndGet();
                            } catch (RuntimeException ignored) {
                                // Isolate single-record failure (T127).
                            }
                        }, workers));
                    }
                    for (CompletableFuture<Void> f : futures) {
                        f.join();
                    }
                }
                if (due.size() < pageSize) {
                    break;
                }
                RefundRecord last = due.getLast();
                afterNextRetryAt = last.nextRetryAt();
                afterRefundId = last.refundId();
            }
        }
        return processed.get();
    }

    public RefundRecord invokeRefundGateway(RefundRecord record) {
        Instant now = clock.instant();
        // The DB lease bumps lease_version and outlives the refund RPC deadline (T099).
        if (!refundRepository.claimDue(record.paymentId(), now, now.plusSeconds(30))) {
            return refundRepository.findByPaymentId(record.paymentId()).orElse(record);
        }
        RefundRecord claimed = refundRepository.findByPaymentId(record.paymentId()).orElse(record);
        if (claimed.status() != RefundStatus.REFUNDING) {
            return claimed;
        }
        long expectedLeaseVersion = claimed.leaseVersion();

        // Separate RPC failure handling strictly from DB transaction & post-commit audit/metrics (T099).
        PaymentGatewayPort.RefundGatewayResult result;
        try {
            result = paymentGatewayPort.refund(claimed.paymentId(), claimed.orderId(), claimed.reason().name());
        } catch (RuntimeException rpcEx) {
            return persistRetry(claimed, expectedLeaseVersion, safeErrorMessage(rpcEx), clock.instant());
        }
        if (result == null || result.status() == null) {
            return persistRetry(claimed, expectedLeaseVersion, "NULL_REFUND_RESULT", clock.instant());
        }

        Instant doneAt = clock.instant();
        return switch (result.status()) {
            case REFUNDED -> {
                RefundRecord refunded = claimed.markRefunded(result.externalRefundId(), doneAt);
                yield persistTerminalRefund(claimed, refunded, expectedLeaseVersion, doneAt);
            }
            case REFUND_FAILED -> {
                RefundRecord failed = claimed.markFailed(result.failReason(), doneAt);
                RefundRecord persisted = persistTerminalRefund(claimed, failed, expectedLeaseVersion, doneAt);
                if (persisted.status() == RefundStatus.REFUND_FAILED) {
                    // Explicit terminal REFUND_FAILED escalates P0 (T108).
                    emitRefundAlertSafely(DiffSeverity.P0);
                }
                yield persisted;
            }
            case PROCESSING -> persistRetry(claimed, expectedLeaseVersion, "PROCESSING", doneAt);
        };
    }

    private RefundRecord persistTerminalRefund(
            RefundRecord claimed,
            RefundRecord target,
            long expectedLeaseVersion,
            Instant now) {
        boolean won = transactionTemplate.executeInTransaction(() -> {
            if (!refundRepository.casUpdateClaimed(target, expectedLeaseVersion)) {
                return false;
            }
            RefundStatus aggregated = aggregateOrderRefundStatus(target.orderId(), target);
            orderRepository.updateRefundStatus(target.orderId(), aggregated, now);
            orderRepository.findById(target.orderId()).ifPresent(order -> transactionTemplate.registerAfterCommit(() ->
                    emitAuditSafely(order, AuditEventType.REFUND_FINALIZED, target.paymentId(), target.status().name(), now)));
            return true;
        });
        if (!won) {
            return refundRepository.findByPaymentId(claimed.paymentId()).orElse(claimed);
        }
        return target;
    }

    private RefundRecord persistRetry(
            RefundRecord claimed,
            long expectedLeaseVersion,
            String errorMessage,
            Instant now) {
        long delaySec = switch (Math.min(claimed.retryCount(), 3)) {
            case 0 -> 10L;
            case 1 -> 20L;
            case 2 -> 30L;
            default -> 60L;
        };
        RefundRecord next = claimed.scheduleRetry(now.plusSeconds(delaySec), errorMessage, now);
        boolean won = transactionTemplate.executeInTransaction(() ->
                refundRepository.casUpdateClaimed(next, expectedLeaseVersion));
        if (!won) {
            return refundRepository.findByPaymentId(claimed.paymentId()).orElse(claimed);
        }
        if (!Duration.between(claimed.createdAt(), now).minus(SUSTAINED_FAILURE_ALERT_THRESHOLD).isNegative()) {
            emitRefundAlertSafely(DiffSeverity.P1);
        }
        return next;
    }

    private RefundStatus aggregateOrderRefundStatus(long orderId, RefundRecord latestRecord) {
        List<RefundRecord> all = refundRepository.findByOrderId(orderId);
        RefundStatus agg = RefundStatus.NONE;
        boolean sawLatest = false;
        for (RefundRecord r : all) {
            RefundRecord effective = r.paymentId().equals(latestRecord.paymentId()) ? latestRecord : r;
            if (r.paymentId().equals(latestRecord.paymentId())) {
                sawLatest = true;
            }
            agg = higherPriority(agg, effective.status());
        }
        if (!sawLatest) {
            agg = higherPriority(agg, latestRecord.status());
        }
        return agg;
    }

    static RefundStatus higherPriority(RefundStatus a, RefundStatus b) {
        return statusPriority(a) >= statusPriority(b) ? a : b;
    }

    private static int statusPriority(RefundStatus status) {
        return switch (status) {
            case REFUND_FAILED -> 3;
            case REFUNDING -> 2;
            case REFUNDED -> 1;
            case NONE -> 0;
        };
    }

    private static String safeErrorMessage(RuntimeException ex) {
        String msg = ex.getMessage();
        if (msg == null || msg.isBlank()) {
            return ex.getClass().getSimpleName();
        }
        return RefundRecord.truncateFailReason(msg);
    }

    private void updateBacklogSafely(long count) {
        try {
            metricsPort.updateBacklogGauge("refund", count);
        } catch (RuntimeException ignored) {
            // Metrics failure never interrupts refund retries.
        }
    }

    private void emitRefundAlertSafely(DiffSeverity severity) {
        try {
            metricsPort.recordReconciliationDiff(
                    ReconciliationDomain.PAYMENT.name().toLowerCase(),
                    DiffType.P5_REFUND_STUCK_OR_FAILED.name(),
                    severity.name()
            );
        } catch (RuntimeException ignored) {
            // Metrics failure must never turn a committed terminal refund into a retry (T099).
        }
    }

    private void emitAuditSafely(SeckillOrder order, AuditEventType type, String bizRefId, String detail, Instant now) {
        try {
            AuditEvent event = new AuditEvent(
                    idGenerator.nextId(), order.campaignId(), order.skuId(), order.orderId(), order.userId(),
                    type, 0, bizRefId, detail, "REFUND_SERVICE", now
            );
            try {
                orderAsyncEventPort.publishAuditEvent(event);
            } catch (RuntimeException mqEx) {
                auditEventRepository.saveIgnore(event);
            }
        } catch (RuntimeException ignored) {
            // Post-commit audit failure must never roll back or re-enter refund retry (T099); reconciliation backfills (T103).
        }
    }
}
