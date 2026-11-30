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
import com.xfwang1993.seckill.domain.order.RefundStatus;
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
 * Domain 2 payment reconciliation (L2 30m incremental lookback + L3/T+1 bidirectional ledger diff,
 * US14, T083, T107, T108, T131).
 *
 * <p>Auto-heals P1/P2/P4/P5 with accurate OPEN -> AUTO_HEALED lifecycle transitions; escalates explicit
 * terminal {@code REFUND_FAILED} as P0 while keeping retrying {@code REFUNDING > 60s} as P1;
 * strictly NEVER auto-rolls back P3 (escalates P0); logs P7 paid amount diff only (C-14).
 */
public final class ReconcilePaymentUseCase {

    private static final int PAGE_SIZE = 200;
    private static final int MAX_PAGES = 200;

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
     * L2 incremental reconciliation (every 5 minutes, full paginated 30-minute lookback, T107, T108, T131).
     */
    public int reconcileIncremental(String batchKey) {
        Instant now = clock.instant();
        int diffs = 0;

        // 1. Paginated compensation of pending payment creation > 30s.
        Instant pendingCutoff = now.minusSeconds(30);
        Instant payAfterUpdated = null;
        long payAfterId = 0L;
        for (int p = 0; p < MAX_PAGES; p++) {
            List<SeckillOrder> pendingPay = orderRepository.findPendingPaymentCreateForCompensate(
                    pendingCutoff, payAfterUpdated, payAfterId, PAGE_SIZE);
            if (pendingPay.isEmpty()) {
                break;
            }
            for (SeckillOrder order : pendingPay) {
                try {
                    getOrCreatePaymentUseCase.compensateAsync(order.orderId());
                } catch (RuntimeException ignored) {
                    // Retry next sweep.
                }
            }
            if (pendingPay.size() < PAGE_SIZE) {
                break;
            }
            SeckillOrder last = pendingPay.getLast();
            payAfterUpdated = last.updatedAt();
            payAfterId = last.orderId();
        }

        // 2. Paginated 30m scan of ALL canceled orders with a paymentId (T107: never truncated at 200).
        Instant canceledFrom = now.minus(Duration.ofMinutes(30));
        Instant cancelAfterAt = null;
        long cancelAfterId = 0L;
        for (int p = 0; p < MAX_PAGES; p++) {
            List<SeckillOrder> canceledWithPay = orderRepository.findCanceledWithPaymentBetween(
                    canceledFrom, now, cancelAfterAt, cancelAfterId, PAGE_SIZE);
            if (canceledWithPay.isEmpty()) {
                break;
            }
            for (SeckillOrder order : canceledWithPay) {
                if (order.paymentId() == null) {
                    continue;
                }
                Optional<RefundRecord> existingRefund = refundRepository.findByPaymentId(order.paymentId());
                if (existingRefund.isPresent()) {
                    if (existingRefund.get().status() == RefundStatus.REFUNDED) {
                        reconciliationRepository.markResolved(
                                ReconciliationDomain.PAYMENT, DiffType.P2_CANCELED_PAID_NO_REFUND,
                                order.orderId(), order.paymentId(), order.campaignId(), order.skuId(),
                                "CANCELED+REFUNDED", now);
                    }
                    continue;
                }
                try {
                    PaymentGatewayPort.PaymentStatusSnapshot snapshot = paymentGatewayPort.queryPaymentStatus(order.paymentId());
                    if (snapshot != null && snapshot.status() == PaymentGatewayPort.RemotePaymentStatus.PAID) {
                        RefundRecord result = executeRefundUseCase.initiateAndExecute(
                                order.orderId(), order.paymentId(), RefundReason.RECONCILE_COMPENSATION,
                                snapshot.paidAmount(), snapshot.paidAt());
                        boolean healed = result != null && result.status() == RefundStatus.REFUNDED;
                        recordDiff(batchKey, DiffType.P2_CANCELED_PAID_NO_REFUND, DiffSeverity.P2,
                                order.campaignId(), order.skuId(), order.orderId(), order.paymentId(),
                                "CANCELED+REFUNDED",
                                healed ? "CANCELED+REFUNDED" : "CANCELED+REMOTE_PAID_REFUND_" + (result == null ? "UNKNOWN" : result.status()),
                                healed ? ResolutionStatus.AUTO_HEALED : ResolutionStatus.OPEN,
                                healed ? now : null, now);
                        diffs++;
                    }
                } catch (RuntimeException ignored) {
                    // Retry next 5m cycle.
                }
            }
            if (canceledWithPay.size() < PAGE_SIZE) {
                break;
            }
            SeckillOrder last = canceledWithPay.getLast();
            cancelAfterAt = last.canceledAt();
            cancelAfterId = last.orderId();
        }

        // 3. Paginated scan of stuck REFUNDING records (>60s) with campaignId/skuId enrichment and accurate P0/P1/AUTO_HEALED lifecycle (T108, T131).
        Instant stuckCutoff = now.minusSeconds(60);
        Instant refAfterCreated = null;
        long refAfterId = 0L;
        for (int p = 0; p < MAX_PAGES; p++) {
            List<RefundRecord> stuckRefunds = refundRepository.findRefundingOlderThan(
                    stuckCutoff, refAfterCreated, refAfterId, PAGE_SIZE);
            if (stuckRefunds.isEmpty()) {
                break;
            }
            for (RefundRecord record : stuckRefunds) {
                Optional<SeckillOrder> orderOpt = orderRepository.findById(record.orderId());
                Long campaignId = orderOpt.map(SeckillOrder::campaignId).orElse(null);
                String skuId = orderOpt.map(SeckillOrder::skuId).orElse(null);
                RefundRecord after = record;
                try {
                    after = executeRefundUseCase.invokeRefundGateway(record);
                } catch (RuntimeException ignored) {
                    // Keep record state and record OPEN diff below.
                }
                if (after.status() == RefundStatus.REFUNDED) {
                    recordDiff(batchKey, DiffType.P5_REFUND_STUCK_OR_FAILED, DiffSeverity.P1,
                            campaignId, skuId, record.orderId(), record.paymentId(),
                            "REFUNDED", "REFUNDED_AFTER_RETRY", ResolutionStatus.AUTO_HEALED, now, now);
                } else if (after.status() == RefundStatus.REFUND_FAILED) {
                    // Explicit terminal REFUND_FAILED escalates to P0 OPEN (T108).
                    recordDiff(batchKey, DiffType.P5_REFUND_STUCK_OR_FAILED, DiffSeverity.P0,
                            campaignId, skuId, record.orderId(), record.paymentId(),
                            "REFUNDED", "LOCAL_REFUND_FAILED:" + after.failReason(),
                            ResolutionStatus.OPEN, null, now);
                    diffs++;
                } else {
                    recordDiff(batchKey, DiffType.P5_REFUND_STUCK_OR_FAILED, DiffSeverity.P1,
                            campaignId, skuId, record.orderId(), record.paymentId(),
                            "REFUNDED", "STUCK_REFUNDING>60s", ResolutionStatus.OPEN, null, now);
                    diffs++;
                }
            }
            if (stuckRefunds.size() < PAGE_SIZE) {
                break;
            }
            RefundRecord last = stuckRefunds.getLast();
            refAfterCreated = last.createdAt();
            refAfterId = last.refundId();
        }

        // 4. Paginated scan of explicit terminal REFUND_FAILED rows -> escalate/maintain P0 OPEN (T108).
        long failedAfterId = 0L;
        for (int p = 0; p < MAX_PAGES; p++) {
            List<RefundRecord> failedRefunds = refundRepository.findFailedRefunds(failedAfterId, PAGE_SIZE);
            if (failedRefunds.isEmpty()) {
                break;
            }
            for (RefundRecord record : failedRefunds) {
                Optional<SeckillOrder> orderOpt = orderRepository.findById(record.orderId());
                Long campaignId = orderOpt.map(SeckillOrder::campaignId).orElse(null);
                String skuId = orderOpt.map(SeckillOrder::skuId).orElse(null);
                recordDiff(batchKey, DiffType.P5_REFUND_STUCK_OR_FAILED, DiffSeverity.P0,
                        campaignId, skuId, record.orderId(), record.paymentId(),
                        "REFUNDED", "REFUND_FAILED:" + record.failReason(), ResolutionStatus.OPEN, null, now);
                diffs++;
            }
            if (failedRefunds.size() < PAGE_SIZE) {
                break;
            }
            failedAfterId = failedRefunds.getLast().refundId();
        }

        return diffs;
    }

    /**
     * L3 bidirectional reconciliation against payment system ledger for a time window or campaign (T108, T131).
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
                    // P1: Unilateral remote PAID (missed callback) -> auto-heal to PAID & verify true outcome (T108).
                    Instant eventTime = rec.paidAt() != null ? rec.paidAt() : now;
                    boolean promoted = false;
                    try {
                        promoted = paymentNotificationUseCase.promoteToPaidCas(
                                order, rec.paymentId(), eventTime, rec.paidAmount(), "PAYMENT_RECONCILE");
                    } catch (RuntimeException ignored) {
                        // Leave OPEN if DB/tx failed.
                    }
                    boolean confirmedPaid = promoted || orderRepository.findById(order.orderId())
                            .map(o -> o.status() == OrderStatus.PAID).orElse(false);
                    recordDiff(batchKey, DiffType.P1_MISSING_PAID_NOTIFY, DiffSeverity.WARN,
                            order.campaignId(), order.skuId(), order.orderId(), rec.paymentId(),
                            "PAID", confirmedPaid ? "AUTO_HEALED_PAID" : "LOCAL_PENDING_PAYMENT",
                            confirmedPaid ? ResolutionStatus.AUTO_HEALED : ResolutionStatus.OPEN,
                            confirmedPaid ? now : null, now);
                    diffs++;
                } else if (order.status() == OrderStatus.CANCELED) {
                    // P2: Canceled locally, paid remotely -> auto-trigger refund & reflect true terminal status (T108).
                    Optional<RefundRecord> existingRefund = refundRepository.findByPaymentId(rec.paymentId());
                    if (existingRefund.isEmpty()) {
                        RefundRecord result = executeRefundUseCase.initiateAndExecute(
                                order.orderId(), rec.paymentId(), RefundReason.RECONCILE_COMPENSATION,
                                rec.paidAmount(), rec.paidAt());
                        boolean healed = result != null && result.status() == RefundStatus.REFUNDED;
                        recordDiff(batchKey, DiffType.P2_CANCELED_PAID_NO_REFUND, DiffSeverity.P2,
                                order.campaignId(), order.skuId(), order.orderId(), rec.paymentId(),
                                "REFUNDED", healed ? "REFUNDED" : "CANCELED_REFUND_" + (result == null ? "UNKNOWN" : result.status()),
                                healed ? ResolutionStatus.AUTO_HEALED : ResolutionStatus.OPEN,
                                healed ? now : null, now);
                        diffs++;
                    } else if (existingRefund.get().status() == RefundStatus.REFUNDED) {
                        reconciliationRepository.markResolved(
                                ReconciliationDomain.PAYMENT, DiffType.P2_CANCELED_PAID_NO_REFUND,
                                order.orderId(), rec.paymentId(), order.campaignId(), order.skuId(),
                                "REFUNDED", now);
                    }
                } else if (order.status() == OrderStatus.PAID) {
                    // Close any previously OPEN P1_MISSING_PAID_NOTIFY diff once order is confirmed PAID (T108).
                    reconciliationRepository.markResolved(
                            ReconciliationDomain.PAYMENT, DiffType.P1_MISSING_PAID_NOTIFY,
                            order.orderId(), rec.paymentId(), order.campaignId(), order.skuId(),
                            "CONFIRMED_PAID", now);
                    if (order.paymentId() != null && !order.paymentId().equals(rec.paymentId())) {
                        // P4: Duplicate payment with distinct paymentId -> auto-refund extra payment & verify true status (T108).
                        RefundRecord result = executeRefundUseCase.initiateAndExecute(
                                order.orderId(), rec.paymentId(), RefundReason.DUPLICATE_PAYMENT,
                                rec.paidAmount(), rec.paidAt());
                        boolean healed = result != null && result.status() == RefundStatus.REFUNDED;
                        recordDiff(batchKey, DiffType.P4_DUPLICATE_PAYMENT, DiffSeverity.P1,
                                order.campaignId(), order.skuId(), order.orderId(), rec.paymentId(),
                                "SINGLE_PAYMENT:" + order.paymentId(),
                                healed ? "DUPLICATE_REFUNDED:" + rec.paymentId() : "DUPLICATE_PAYMENT:" + rec.paymentId(),
                                healed ? ResolutionStatus.AUTO_HEALED : ResolutionStatus.OPEN,
                                healed ? now : null, now);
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
                // T108: Explicit terminal REFUND_FAILED MUST escalate as P0 OPEN (distinct from retrying P1).
                recordDiff(batchKey, DiffType.P5_REFUND_STUCK_OR_FAILED, DiffSeverity.P0,
                        order.campaignId(), order.skuId(), order.orderId(), rec.paymentId(),
                        "REFUNDED", "REMOTE_REFUND_FAILED", ResolutionStatus.OPEN, null, now);
                diffs++;
            } else if (rec.refundStatus() == PaymentGatewayPort.RemoteRefundStatus.REFUNDED) {
                reconciliationRepository.markResolved(
                        ReconciliationDomain.PAYMENT, DiffType.P5_REFUND_STUCK_OR_FAILED,
                        order.orderId(), rec.paymentId(), order.campaignId(), order.skuId(),
                        "REMOTE_REFUNDED", now);
            }
        }

        // Reverse check (paginated, T131): local PAID orders must be PAID remotely (P3 -> P0 manual escalation, NEVER auto-rollback!).
        Instant afterPaidAt = null;
        long afterOrderId = 0L;
        for (int p = 0; p < MAX_PAGES; p++) {
            List<SeckillOrder> localPaid = orderRepository.findPaidBetween(
                    optionalCampaignId, start, end, afterPaidAt, afterOrderId, PAGE_SIZE);
            if (localPaid.isEmpty()) {
                break;
            }
            for (SeckillOrder order : localPaid) {
                PaymentGatewayPort.PaymentReconciliationRecord remote = remoteByPaymentId.get(order.paymentId());
                if (remote == null || remote.paymentStatus() != PaymentGatewayPort.RemotePaymentStatus.PAID) {
                    recordDiff(batchKey, DiffType.P3_PAID_LOCAL_UNPAID_REMOTE, DiffSeverity.P0,
                            order.campaignId(), order.skuId(), order.orderId(), order.paymentId(),
                            "REMOTE_PAID", remote == null ? "REMOTE_NOT_FOUND" : "REMOTE_" + remote.paymentStatus(),
                            ResolutionStatus.OPEN, null, now);
                    diffs++;
                }
            }
            if (localPaid.size() < PAGE_SIZE) {
                break;
            }
            SeckillOrder last = localPaid.getLast();
            afterPaidAt = last.paidAt();
            afterOrderId = last.orderId();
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
        ReconciliationRepository.UpsertResult outcome = reconciliationRepository.upsertDiff(diff, now);
        if (outcome == ReconciliationRepository.UpsertResult.INSERTED
                || outcome == ReconciliationRepository.UpsertResult.ESCALATED) {
            metricsPort.recordReconciliationDiff(
                    ReconciliationDomain.PAYMENT.name().toLowerCase(),
                    diffType.name(),
                    severity.name()
            );
        }
    }
}
