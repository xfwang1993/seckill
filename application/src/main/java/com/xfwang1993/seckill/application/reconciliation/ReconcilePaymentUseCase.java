package com.xfwang1993.seckill.application.reconciliation;

import com.xfwang1993.seckill.application.order.ExecuteRefundUseCase;
import com.xfwang1993.seckill.application.order.GetOrCreatePaymentUseCase;
import com.xfwang1993.seckill.application.order.HandlePaymentNotificationUseCase;
import com.xfwang1993.seckill.application.port.PaymentGatewayPort;
import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.domain.order.OrderStatus;
import com.xfwang1993.seckill.domain.order.RefundReason;
import com.xfwang1993.seckill.domain.order.RefundRecord;
import com.xfwang1993.seckill.domain.order.RefundRecordRepository;
import com.xfwang1993.seckill.domain.order.SeckillOrder;
import com.xfwang1993.seckill.domain.order.SeckillOrderRepository;
import com.xfwang1993.seckill.domain.reconciliation.DiffSeverity;
import com.xfwang1993.seckill.domain.reconciliation.DiffType;
import com.xfwang1993.seckill.domain.reconciliation.ReconciliationDiff;
import com.xfwang1993.seckill.domain.reconciliation.ReconciliationDomain;
import com.xfwang1993.seckill.domain.reconciliation.ReconciliationRepository;
import com.xfwang1993.seckill.domain.reconciliation.ResolutionStatus;
import com.xfwang1993.seckill.domain.shared.IdGenerator;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Domain 2 payment reconciliation (L2 30m incremental lookback + L3/T+1 bidirectional ledger diff, US14, T083).
 *
 * <p>Auto-heals P1/P2/P4/P5; strictly NEVER auto-rolls back P3 (escalates P0); logs P7 paid amount diff only (C-14).
 */
public final class ReconcilePaymentUseCase {

    private final SeckillOrderRepository orderRepository;
    private final RefundRecordRepository refundRepository;
    private final PaymentGatewayPort paymentGatewayPort;
    private final GetOrCreatePaymentUseCase getOrCreatePaymentUseCase;
    private final HandlePaymentNotificationUseCase paymentNotificationUseCase;
    private final ExecuteRefundUseCase executeRefundUseCase;
    private final ReconciliationRepository reconciliationRepository;
    private final PurchaseMetricsPort metricsPort;
    private final IdGenerator idGenerator;
    private final Clock clock;

    public ReconcilePaymentUseCase(
            SeckillOrderRepository orderRepository,
            RefundRecordRepository refundRepository,
            PaymentGatewayPort paymentGatewayPort,
            GetOrCreatePaymentUseCase getOrCreatePaymentUseCase,
            HandlePaymentNotificationUseCase paymentNotificationUseCase,
            ExecuteRefundUseCase executeRefundUseCase,
            ReconciliationRepository reconciliationRepository,
            PurchaseMetricsPort metricsPort,
            IdGenerator idGenerator,
            Clock clock) {
        this.orderRepository = Objects.requireNonNull(orderRepository);
        this.refundRepository = Objects.requireNonNull(refundRepository);
        this.paymentGatewayPort = Objects.requireNonNull(paymentGatewayPort);
        this.getOrCreatePaymentUseCase = Objects.requireNonNull(getOrCreatePaymentUseCase);
        this.paymentNotificationUseCase = Objects.requireNonNull(paymentNotificationUseCase);
        this.executeRefundUseCase = Objects.requireNonNull(executeRefundUseCase);
        this.reconciliationRepository = Objects.requireNonNull(reconciliationRepository);
        this.metricsPort = Objects.requireNonNull(metricsPort);
        this.idGenerator = Objects.requireNonNull(idGenerator);
        this.clock = Objects.requireNonNull(clock);
    }

    /**
     * L2 incremental reconciliation (every 5 minutes, 30-minute lookback).
     */
    public int reconcileIncremental(String batchKey) {
        Instant now = clock.instant();
        int diffs = 0;

        // 1. Compensate pending payment creation > 30s.
        List<SeckillOrder> pendingPay = orderRepository.findPendingPaymentCreateForCompensate(now.minusSeconds(30), 200);
        for (SeckillOrder order : pendingPay) {
            getOrCreatePaymentUseCase.compensateAsync(order.orderId());
        }

        // 2. Actively query payment status for orders canceled within last 30m that already had a paymentId (catch lost late-pay callbacks).
        List<SeckillOrder> canceledWithPay = orderRepository.findCanceledWithPaymentBetween(
                now.minus(Duration.ofMinutes(30)), now, 200);
        for (SeckillOrder order : canceledWithPay) {
            if (order.paymentId() == null) {
                continue;
            }
            if (refundRepository.findByPaymentId(order.paymentId()).isPresent()) {
                continue;
            }
            try {
                PaymentGatewayPort.PaymentStatusSnapshot snapshot = paymentGatewayPort.queryPaymentStatus(order.paymentId());
                if (snapshot.status() == PaymentGatewayPort.RemotePaymentStatus.PAID) {
                    executeRefundUseCase.initiateAndExecute(order.orderId(), order.paymentId(), RefundReason.RECONCILE_COMPENSATION);
                    recordDiff(batchKey, DiffType.P2_CANCELED_PAID_NO_REFUND, DiffSeverity.P2,
                            order.campaignId(), order.skuId(), order.orderId(), order.paymentId(),
                            "CANCELED+REFUNDED", "CANCELED+REMOTE_PAID_NO_REFUND",
                            ResolutionStatus.AUTO_HEALED, now, now);
                    diffs++;
                }
            } catch (RuntimeException ignored) {
                // Retry next 5m cycle.
            }
        }

        // 3. Retry REFUNDING records older than 60s and alert P1.
        List<RefundRecord> stuckRefunds = refundRepository.findRefundingOlderThan(now.minusSeconds(60), 200);
        for (RefundRecord record : stuckRefunds) {
            executeRefundUseCase.invokeRefundGateway(record);
            recordDiff(batchKey, DiffType.P5_REFUND_STUCK_OR_FAILED, DiffSeverity.P1,
                    null, null, record.orderId(), record.paymentId(),
                    "REFUNDED", "STUCK_REFUNDING>60s",
                    ResolutionStatus.OPEN, null, now);
            diffs++;
        }

        return diffs;
    }

    /**
     * L3 bidirectional reconciliation against payment system ledger for a time window or campaign.
     */
    public int reconcileBidirectional(String batchKey, Long optionalCampaignId, Instant start, Instant end) {
        Instant now = clock.instant();
        List<PaymentGatewayPort.PaymentReconciliationRecord> remoteRecords =
                paymentGatewayPort.queryPaymentReconciliationRecords(start, end);
        Map<String, PaymentGatewayPort.PaymentReconciliationRecord> remoteByPaymentId = new HashMap<>();
        int diffs = 0;

        for (PaymentGatewayPort.PaymentReconciliationRecord rec : remoteRecords) {
            remoteByPaymentId.put(rec.paymentId(), rec);
            Optional<SeckillOrder> orderOpt = orderRepository.findById(rec.orderId());
            if (orderOpt.isEmpty()) {
                continue;
            }
            SeckillOrder order = orderOpt.get();
            if (optionalCampaignId != null && order.campaignId() != optionalCampaignId) {
                continue;
            }

            if (rec.paymentStatus() == PaymentGatewayPort.RemotePaymentStatus.PAID) {
                if (order.status() == OrderStatus.PENDING_PAYMENT) {
                    // P1: Unilateral remote PAID (missed callback) -> auto-heal to PAID & trigger channel deduct.
                    Instant paidAt = rec.paidAt() != null ? rec.paidAt() : now;
                    paymentNotificationUseCase.promoteToPaidCas(order, rec.paymentId(), paidAt, rec.paidAmount());
                    recordDiff(batchKey, DiffType.P1_MISSING_PAID_NOTIFY, DiffSeverity.WARN,
                            order.campaignId(), order.skuId(), order.orderId(), rec.paymentId(),
                            "PAID", "LOCAL_PENDING_PAYMENT", ResolutionStatus.AUTO_HEALED, now, now);
                    diffs++;
                } else if (order.status() == OrderStatus.CANCELED) {
                    // P2: Canceled locally, paid remotely -> auto-trigger idempotent refund if absent.
                    if (refundRepository.findByPaymentId(rec.paymentId()).isEmpty()) {
                        executeRefundUseCase.initiateAndExecute(order.orderId(), rec.paymentId(), RefundReason.RECONCILE_COMPENSATION);
                        recordDiff(batchKey, DiffType.P2_CANCELED_PAID_NO_REFUND, DiffSeverity.P2,
                                order.campaignId(), order.skuId(), order.orderId(), rec.paymentId(),
                                "REFUNDING", "CANCELED_WITHOUT_REFUND", ResolutionStatus.AUTO_HEALED, now, now);
                        diffs++;
                    }
                } else if (order.status() == OrderStatus.PAID) {
                    if (order.paymentId() != null && !order.paymentId().equals(rec.paymentId())) {
                        // P4: Duplicate payment with distinct paymentId -> auto-refund extra payment (BR-15 ③).
                        executeRefundUseCase.initiateAndExecute(order.orderId(), rec.paymentId(), RefundReason.DUPLICATE_PAYMENT);
                        recordDiff(batchKey, DiffType.P4_DUPLICATE_PAYMENT, DiffSeverity.P1,
                                order.campaignId(), order.skuId(), order.orderId(), rec.paymentId(),
                                "SINGLE_PAYMENT:" + order.paymentId(), "DUPLICATE_PAYMENT:" + rec.paymentId(),
                                ResolutionStatus.AUTO_HEALED, now, now);
                        diffs++;
                    } else if (rec.paidAmount() != null && rec.paidAmount().compareTo(order.activityPrice().amount()) != 0) {
                        // P7: Paid amount audit log only — NEVER blocks or rolls back (C-14, FR-10.7).
                        recordDiff(batchKey, DiffType.P7_AMOUNT_AUDIT_DIFF, DiffSeverity.INFO,
                                order.campaignId(), order.skuId(), order.orderId(), rec.paymentId(),
                                "activityPrice=" + order.activityPrice().toPlainString(),
                                "paidAmount=" + rec.paidAmount().toPlainString(),
                                ResolutionStatus.IGNORED, now, now);
                    }
                }
            }

            if (rec.refundStatus() == PaymentGatewayPort.RemoteRefundStatus.REFUND_FAILED) {
                recordDiff(batchKey, DiffType.P5_REFUND_STUCK_OR_FAILED, DiffSeverity.P1,
                        order.campaignId(), order.skuId(), order.orderId(), rec.paymentId(),
                        "REFUNDED", "REMOTE_REFUND_FAILED", ResolutionStatus.OPEN, null, now);
                diffs++;
            }
        }

        // Reverse check: local PAID orders must be PAID remotely (P3 -> P0 manual escalation, NEVER auto-rollback!).
        for (SeckillOrder order : orderRepository.findPaidBetween(optionalCampaignId, start, end)) {
            PaymentGatewayPort.PaymentReconciliationRecord remote = remoteByPaymentId.get(order.paymentId());
            if (remote == null || remote.paymentStatus() != PaymentGatewayPort.RemotePaymentStatus.PAID) {
                recordDiff(batchKey, DiffType.P3_PAID_LOCAL_UNPAID_REMOTE, DiffSeverity.P0,
                        order.campaignId(), order.skuId(), order.orderId(), order.paymentId(),
                        "REMOTE_PAID", remote == null ? "REMOTE_NOT_FOUND" : "REMOTE_" + remote.paymentStatus(),
                        ResolutionStatus.OPEN, null, now);
                diffs++;
            }
        }
        return diffs;
    }

    private void recordDiff(
            String batchKey,
            DiffType diffType,
            DiffSeverity severity,
            Long campaignId,
            String skuId,
            long orderId,
            String paymentId,
            String expected,
            String actual,
            ResolutionStatus status,
            Instant resolvedAt,
            Instant now) {
        ReconciliationDiff diff = new ReconciliationDiff(
                idGenerator.nextId(), batchKey, ReconciliationDomain.PAYMENT,
                diffType, severity, campaignId, skuId, orderId, paymentId,
                expected, actual, status, resolvedAt, now
        );
        if (reconciliationRepository.saveIfAbsent(diff)) {
            metricsPort.recordReconciliationDiff(
                    ReconciliationDomain.PAYMENT.name().toLowerCase(),
                    diffType.name(),
                    severity.name()
            );
        }
    }
}
