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

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Idempotent refund execution and retry use case keyed uniquely by {@code paymentId}
 * (US12, FR-10.3, FR-15, BR-15 ③, AC-9, NFR-14).
 */
public final class ExecuteRefundUseCase {

    private static final Duration SUSTAINED_FAILURE_ALERT_THRESHOLD = Duration.ofSeconds(60);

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
        Instant now = clock.instant();
        RefundRecord initial = RefundRecord.createInitial(idGenerator.nextId(), orderId, paymentId, reason, now);
        boolean inserted = transactionTemplate.executeInTransaction(() -> {
            if (refundRepository.insertIfAbsent(initial)) {
                orderRepository.updateRefundStatus(orderId, RefundStatus.REFUNDING, now);
                orderRepository.findById(orderId).ifPresent(order -> transactionTemplate.registerAfterCommit(() ->
                        emitAudit(order, AuditEventType.REFUND_INITIATED, paymentId, reason.name(), now)));
                return true;
            }
            return false;
        });
        if (!inserted) return refundRepository.findByPaymentId(paymentId).orElseThrow();
        return invokeRefundGateway(initial);
    }

    /**
     * Retries due {@code REFUNDING} records (scheduled every 10s by {@code seckill_refund_retry}).
     */
    public int retryDueRefunds(int batchSize) {
        Instant now = clock.instant();
        List<RefundRecord> due = refundRepository.findRefundingDue(now, batchSize);
        metricsPort.updateBacklogGauge("refund", due.size());
        int processed = 0;
        for (RefundRecord record : due) {
            invokeRefundGateway(record);
            processed++;
        }
        return processed;
    }

    public RefundRecord invokeRefundGateway(RefundRecord record) {
        Instant now = clock.instant();
        // The DB lease outlives the refund RPC deadline. A crashed owner can be retried with the same paymentId.
        if (!refundRepository.claimDue(record.paymentId(), now, now.plusSeconds(30))) {
            return refundRepository.findByPaymentId(record.paymentId()).orElseThrow();
        }
        try {
            PaymentGatewayPort.RefundGatewayResult result =
                    paymentGatewayPort.refund(record.paymentId(), record.orderId(), record.reason().name());
            return switch (result.status()) {
                case REFUNDED -> {
                    RefundRecord refunded = record.markRefunded(result.externalRefundId(), now);
                    persistTerminalRefund(refunded, RefundStatus.REFUNDED, now);
                    yield refunded;
                }
                case REFUND_FAILED -> {
                    RefundRecord failed = record.markFailed(result.failReason(), now);
                    persistTerminalRefund(failed, RefundStatus.REFUND_FAILED, now);
                    metricsPort.recordReconciliationDiff(
                            ReconciliationDomain.PAYMENT.name().toLowerCase(),
                            DiffType.P5_REFUND_STUCK_OR_FAILED.name(),
                            DiffSeverity.P1.name()
                    );
                    yield failed;
                }
                case PROCESSING -> scheduleRetry(record, "PROCESSING", now);
            };
        } catch (RuntimeException ex) {
            return scheduleRetry(record, ex.getMessage(), now);
        }
    }

    private void persistTerminalRefund(RefundRecord record, RefundStatus targetStatus, Instant now) {
        transactionTemplate.executeInTransactionWithoutResult(() -> {
            refundRepository.update(record);
            orderRepository.updateRefundStatus(record.orderId(), targetStatus, now);
            orderRepository.findById(record.orderId()).ifPresent(order -> transactionTemplate.registerAfterCommit(() ->
                    emitAudit(order, AuditEventType.REFUND_FINALIZED, record.paymentId(), targetStatus.name(), now)));
        });
    }

    private RefundRecord scheduleRetry(RefundRecord record, String errorMessage, Instant now) {
        long delaySec = switch (Math.min(record.retryCount(), 3)) {
            case 0 -> 10L;
            case 1 -> 20L;
            case 2 -> 30L;
            default -> 60L;
        };
        RefundRecord next = record.scheduleRetry(now.plusSeconds(delaySec), errorMessage, now);
        transactionTemplate.executeInTransactionWithoutResult(() -> refundRepository.update(next));

        if (!Duration.between(record.createdAt(), now).minus(SUSTAINED_FAILURE_ALERT_THRESHOLD).isNegative()) {
            metricsPort.recordReconciliationDiff(
                    ReconciliationDomain.PAYMENT.name().toLowerCase(),
                    DiffType.P5_REFUND_STUCK_OR_FAILED.name(),
                    DiffSeverity.P1.name()
            );
        }
        return next;
    }

    private void emitAudit(SeckillOrder order, AuditEventType type, String bizRefId, String detail, Instant now) {
        AuditEvent event = new AuditEvent(
                idGenerator.nextId(), order.campaignId(), order.skuId(), order.orderId(), order.userId(),
                type, 0, bizRefId, detail, "REFUND_SERVICE", now
        );
        try {
            orderAsyncEventPort.publishAuditEvent(event);
        } catch (RuntimeException ex) {
            auditEventRepository.saveIgnore(event);
        }
    }
}
