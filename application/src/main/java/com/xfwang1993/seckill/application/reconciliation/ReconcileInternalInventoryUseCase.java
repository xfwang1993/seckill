package com.xfwang1993.seckill.application.reconciliation;

import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.application.port.QuotaReservationPort;
import com.xfwang1993.seckill.domain.audit.AuditEvent;
import com.xfwang1993.seckill.domain.audit.AuditEventRepository;
import com.xfwang1993.seckill.domain.audit.AuditEventType;
import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.campaign.CampaignRepository;
import com.xfwang1993.seckill.domain.campaign.CampaignSku;
import com.xfwang1993.seckill.domain.campaign.CampaignStatus;
import com.xfwang1993.seckill.domain.order.CancelReason;
import com.xfwang1993.seckill.domain.order.ChannelDeductStatus;
import com.xfwang1993.seckill.domain.order.OrderStatus;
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
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;

/**
 * Domain 1 internal consistency reconciliation (Redis vs MySQL stock/orders/audit conservation,
 * US14, T082, T101, T103, T104, T118).
 */
public final class ReconcileInternalInventoryUseCase {

    public static final String CAMPAIGN_SCOPE_SKU_MARKER = "__campaign__";
    private static final Duration LATE_CANCEL_GRACE_WINDOW = Duration.ofMinutes(15);
    private static final int SNAPSHOT_STABILIZE_ATTEMPTS = 3;

    private final CampaignRepository campaignRepository;
    private final SeckillOrderRepository orderRepository;
    private final RefundRecordRepository refundRepository;
    private final AuditEventRepository auditEventRepository;
    private final QuotaReservationPort quotaReservationPort;
    private final ReconciliationRepository reconciliationRepository;
    private final PurchaseMetricsPort metricsPort;
    private final IdGenerator idGenerator;
    private final Clock clock;

    public ReconcileInternalInventoryUseCase(
            CampaignRepository campaignRepository,
            SeckillOrderRepository orderRepository,
            RefundRecordRepository refundRepository,
            AuditEventRepository auditEventRepository,
            QuotaReservationPort quotaReservationPort,
            ReconciliationRepository reconciliationRepository,
            PurchaseMetricsPort metricsPort,
            IdGenerator idGenerator,
            Clock clock) {
        this.campaignRepository = Objects.requireNonNull(campaignRepository);
        this.orderRepository = Objects.requireNonNull(orderRepository);
        this.refundRepository = Objects.requireNonNull(refundRepository);
        this.auditEventRepository = Objects.requireNonNull(auditEventRepository);
        this.quotaReservationPort = Objects.requireNonNull(quotaReservationPort);
        this.reconciliationRepository = Objects.requireNonNull(reconciliationRepository);
        this.metricsPort = Objects.requireNonNull(metricsPort);
        this.idGenerator = Objects.requireNonNull(idGenerator);
        this.clock = Objects.requireNonNull(clock);
    }

    private record SkuSnapshot(CampaignSku sku, List<SeckillOrder> orders) {
    }

    public int reconcileAll(String batchKey) {
        int diffs = 0;
        for (Campaign campaign : campaignRepository.findAll()) {
            diffs += reconcileCampaign(campaign, batchKey);
        }
        return diffs;
    }

    /**
     * Scoped incremental scan covering only active or recently ended campaigns since {@code endedAfter} (T118).
     */
    public int reconcileActiveOrRecent(String batchKey, Instant endedAfter) {
        int diffs = 0;
        for (Campaign campaign : campaignRepository.findCampaignsActiveOrEndedSince(endedAfter)) {
            diffs += reconcileCampaign(campaign, batchKey);
        }
        return diffs;
    }

    public int reconcileCampaign(Campaign campaign, String batchKey) {
        Instant now = clock.instant();
        int diffs = 0;
        List<CampaignSku> skus = campaignRepository.findSkusByCampaignId(campaign.campaignId());
        for (CampaignSku skuSummary : skus) {
            Optional<SkuSnapshot> snapshotOpt = loadConsistentSnapshot(campaign.campaignId(), skuSummary.skuId());
            if (snapshotOpt.isEmpty()) {
                // Concurrent hot updates prevented a version-stable snapshot on this tick; defer rather than false-alerting P0 (T101).
                continue;
            }
            CampaignSku sku = snapshotOpt.get().sku();
            List<SeckillOrder> orders = snapshotOpt.get().orders();

            long paidOrders = 0;
            long pendingOrders = 0;
            for (SeckillOrder order : orders) {
                if (order.status() == OrderStatus.PAID) {
                    paidOrders++;
                } else if (order.status() == OrderStatus.PENDING_PAYMENT) {
                    pendingOrders++;
                }
            }

            // 1. Verify four-term conservation & order counts on a version-consistent snapshot (NFR-4, NFR-12, T101).
            boolean conservationBroken = (sku.soldStock() + sku.pendingStock() + sku.remainingStock() != sku.totalStock())
                    || sku.remainingStock() < 0
                    || sku.soldStock() != paidOrders
                    || sku.pendingStock() != pendingOrders;
            if (conservationBroken) {
                metricsPort.recordInvariantViolation("ledger_mismatch");
                recordDiff(batchKey, DiffType.INTERNAL_STOCK_DRIFT, DiffSeverity.P0,
                        campaign.campaignId(), sku.skuId(), 0L, "",
                        "total=" + sku.totalStock() + ",paidOrders=" + paidOrders + ",pendingOrders=" + pendingOrders,
                        "sold=" + sku.soldStock() + ",pending=" + sku.pendingStock() + ",remaining=" + sku.remainingStock(),
                        ResolutionStatus.OPEN, null, now);
                diffs++;
            }

            // 2. Compare Redis stock against MySQL remaining_stock accounting for committed-uncleaned reservations & unsynced cancels (T101).
            diffs += reconcileRedisStock(campaign, sku.skuId(), batchKey, now);

            // 3. Rebuild ALL lost async audit trail rows from authoritative seckill_order + seckill_refund_record (T103).
            for (SeckillOrder order : orders) {
                rebuildMissingOrderAudits(order);
            }

            // 4. Attribute local-fault undersell quantitatively when campaign ended with unexplained leftover stock (NFR-5, T104).
            if (campaign.statusAt(now) == CampaignStatus.ENDED && sku.remainingStock() > 0) {
                evaluateLocalFaultUndersell(campaign, sku, orders, batchKey, now);
            }
        }
        return diffs;
    }

    private int reconcileRedisStock(Campaign campaign, String skuId, String batchKey, Instant now) {
        OptionalInt redisStockOpt = quotaReservationPort.getCurrentStock(campaign.campaignId(), skuId);
        if (redisStockOpt.isEmpty()) {
            return 0;
        }
        int observedStock = redisStockOpt.getAsInt();
        List<Long> resvTickets = quotaReservationPort.findReservationTicketIds(campaign.campaignId(), skuId);
        int observedResvSize = !resvTickets.isEmpty()
                ? resvTickets.size()
                : quotaReservationPort.countInFlightReservations(campaign.campaignId(), skuId);

        Optional<SkuSnapshot> afterOpt = loadConsistentSnapshot(campaign.campaignId(), skuId);
        if (afterOpt.isEmpty()) {
            return 0;
        }
        CampaignSku skuAfter = afterOpt.get().sku();
        List<SeckillOrder> ordersAfter = afterOpt.get().orders();

        Set<Long> committedTickets = new HashSet<>(ordersAfter.size() * 2);
        int unsyncedCanceled = 0;
        for (SeckillOrder o : ordersAfter) {
            committedTickets.add(o.ticketId());
            if (o.status() == OrderStatus.CANCELED && !o.redisSynced()) {
                unsyncedCanceled++;
            }
        }

        List<Long> committedUncleaned = new java.util.ArrayList<>();
        int genuineUncommitted;
        if (!resvTickets.isEmpty()) {
            int uncommitted = 0;
            for (Long tid : resvTickets) {
                if (committedTickets.contains(tid)) {
                    committedUncleaned.add(tid);
                } else {
                    uncommitted++;
                }
            }
            genuineUncommitted = uncommitted;
        } else {
            genuineUncommitted = observedResvSize;
        }

        // Expected Redis stock = MySQL remaining - genuine uncommitted reservations - canceled orders pending stock_restore.lua.
        int effectiveRedisTotal = observedStock + genuineUncommitted + unsyncedCanceled;
        int mysqlRemaining = skuAfter.remainingStock();

        if (effectiveRedisTotal == mysqlRemaining) {
            // Zero true drift! Clean up any stale committed reservation entries safely without touching stockKey.
            for (Long tid : committedUncleaned) {
                try {
                    quotaReservationPort.removeReservation(campaign.campaignId(), skuId, tid);
                } catch (RuntimeException ignored) {
                    // Best-effort cleanup.
                }
            }
            return 0;
        }

        // Never repair Redis UPWARD while canceled orders with redis_synced=0 or committed-uncleaned reservations are in flight,
        // because pending stock_restore.lua would otherwise double-increment Redis.
        if (effectiveRedisTotal < mysqlRemaining && (unsyncedCanceled > 0 || !committedUncleaned.isEmpty())) {
            for (Long tid : committedUncleaned) {
                try {
                    quotaReservationPort.removeReservation(campaign.campaignId(), skuId, tid);
                } catch (RuntimeException ignored) {
                    // Best-effort cleanup.
                }
            }
            return 0;
        }

        int targetBaseForLua = Math.max(0, mysqlRemaining + committedUncleaned.size() - unsyncedCanceled);
        if (quotaReservationPort.reconcileStock(campaign.campaignId(), skuId, observedStock, observedResvSize, targetBaseForLua)) {
            for (Long tid : committedUncleaned) {
                try {
                    quotaReservationPort.removeReservation(campaign.campaignId(), skuId, tid);
                } catch (RuntimeException ignored) {
                    // Best-effort cleanup.
                }
            }
            recordDiff(batchKey, DiffType.INTERNAL_STOCK_DRIFT,
                    effectiveRedisTotal > mysqlRemaining ? DiffSeverity.P1 : DiffSeverity.P2,
                    campaign.campaignId(), skuId, 0L, "",
                    "mysqlRemaining=" + mysqlRemaining + ",unsyncedCanceled=" + unsyncedCanceled,
                    "redisStock=" + observedStock + ",genuineInFlight=" + genuineUncommitted
                            + ",committedUncleaned=" + committedUncleaned.size(),
                    ResolutionStatus.AUTO_HEALED, now, now);
            return 1;
        }
        return 0;
    }

    private void rebuildMissingOrderAudits(SeckillOrder order) {
        // 1. STOCK_DEDUCT
        if (!auditEventRepository.existsByOrderAndType(order.orderId(), AuditEventType.STOCK_DEDUCT)) {
            auditEventRepository.saveIgnore(new AuditEvent(
                    idGenerator.nextId(), order.campaignId(), order.skuId(), order.orderId(), order.userId(),
                    AuditEventType.STOCK_DEDUCT, -1, Long.toString(order.ticketId()),
                    "ORDER_CREATED", "ORDER_CREATE_CONSUMER", order.createdAt()
            ));
        }
        // 2. ORDER_PAID & EXTERNAL_DEDUCT
        if (order.status() == OrderStatus.PAID) {
            Instant paidTs = order.paidAt() != null ? order.paidAt() : order.updatedAt();
            String payRef = (order.paymentId() != null && !order.paymentId().isBlank())
                    ? order.paymentId()
                    : Long.toString(order.orderId());
            if (!auditEventRepository.existsByOrderAndType(order.orderId(), AuditEventType.ORDER_PAID)) {
                auditEventRepository.saveIgnore(new AuditEvent(
                        idGenerator.nextId(), order.campaignId(), order.skuId(), order.orderId(), order.userId(),
                        AuditEventType.ORDER_PAID, 0, payRef, "PAID", "PAYMENT_CALLBACK", paidTs
                ));
            }
            if (order.channelDeductStatus() == ChannelDeductStatus.SUCCEEDED
                    && !auditEventRepository.existsByOrderAndType(order.orderId(), AuditEventType.EXTERNAL_DEDUCT)) {
                auditEventRepository.saveIgnore(new AuditEvent(
                        idGenerator.nextId(), order.campaignId(), order.skuId(), order.orderId(), order.userId(),
                        AuditEventType.EXTERNAL_DEDUCT, 0, Long.toString(order.orderId()),
                        "DEDUCTED", "CHANNEL_DEDUCT_CONSUMER", paidTs
                ));
            }
        }
        // 3. ORDER_CANCELED_* & STOCK_RESTORE
        if (order.status() == OrderStatus.CANCELED) {
            CancelReason reason = order.cancelReason() != null ? order.cancelReason() : CancelReason.TIMEOUT;
            AuditEventType cancelType = switch (reason) {
                case TIMEOUT -> AuditEventType.ORDER_CANCELED_TIMEOUT;
                case USER_CANCEL -> AuditEventType.ORDER_CANCELED_USER;
                case PAYMENT_FAILED -> AuditEventType.ORDER_CANCELED_PAY_FAILED;
            };
            String cancelSource = switch (reason) {
                case TIMEOUT -> "TIMEOUT_VERIFY";
                case USER_CANCEL -> "USER_CANCEL";
                case PAYMENT_FAILED -> "PAYMENT_CALLBACK";
            };
            Instant cancelTs = order.canceledAt() != null ? order.canceledAt() : order.updatedAt();
            String orderRef = Long.toString(order.orderId());
            if (!auditEventRepository.existsByOrderAndType(order.orderId(), cancelType)) {
                auditEventRepository.saveIgnore(new AuditEvent(
                        idGenerator.nextId(), order.campaignId(), order.skuId(), order.orderId(), order.userId(),
                        cancelType, 0, orderRef, reason.name(), cancelSource, cancelTs
                ));
            }
            if (!auditEventRepository.existsByOrderAndType(order.orderId(), AuditEventType.STOCK_RESTORE)) {
                auditEventRepository.saveIgnore(new AuditEvent(
                        idGenerator.nextId(), order.campaignId(), order.skuId(), order.orderId(), order.userId(),
                        AuditEventType.STOCK_RESTORE, +1, orderRef, reason.name(), cancelSource, cancelTs
                ));
            }
        }
        // 4. REFUND_INITIATED & REFUND_FINALIZED
        List<RefundRecord> refunds = refundRepository.findByOrderId(order.orderId());
        for (RefundRecord r : refunds) {
            auditEventRepository.saveIgnore(new AuditEvent(
                    idGenerator.nextId(), order.campaignId(), order.skuId(), order.orderId(), order.userId(),
                    AuditEventType.REFUND_INITIATED, 0, r.paymentId(), r.reason().name(), "REFUND_SERVICE", r.createdAt()
            ));
            if (r.status() == RefundStatus.REFUNDED || r.status() == RefundStatus.REFUND_FAILED) {
                auditEventRepository.saveIgnore(new AuditEvent(
                        idGenerator.nextId(), order.campaignId(), order.skuId(), order.orderId(), order.userId(),
                        AuditEventType.REFUND_FINALIZED, 0, r.paymentId(), r.status().name(), "REFUND_SERVICE", r.updatedAt()
                ));
            }
        }
    }

    private void evaluateLocalFaultUndersell(
            Campaign campaign,
            CampaignSku sku,
            List<SeckillOrder> orders,
            String batchKey,
            Instant now) {
        // NFR-5 ①: Orders canceled within the final 15 minutes (or after campaign end) explain legitimate remaining stock.
        Instant lateCancelStart = campaign.endTime().minus(LATE_CANCEL_GRACE_WINDOW);
        int lateCancelRestored = 0;
        for (SeckillOrder order : orders) {
            if (order.status() == OrderStatus.CANCELED
                    && order.canceledAt() != null
                    && !order.canceledAt().isBefore(lateCancelStart)) {
                lateCancelRestored++;
            }
        }
        int unexplainedRemaining = Math.max(0, sku.remainingStock() - lateCancelRestored);
        if (unexplainedRemaining == 0) {
            return;
        }

        // Sum SKU-scoped + campaign-scoped (e.g. Auth outage) fault rejections within [startTime, endTime).
        long faultRejections = sumFaultRejections(campaign, sku.skuId())
                + sumFaultRejections(campaign, CAMPAIGN_SCOPE_SKU_MARKER);
        if (faultRejections <= 0) {
            return;
        }
        int faultAttributedUndersell = (int) Math.min(unexplainedRemaining, faultRejections);
        recordDiff(batchKey, DiffType.LOCAL_FAULT_UNDERSELL, DiffSeverity.INFO,
                campaign.campaignId(), sku.skuId(), 0L, "",
                "remainingAtEnd=0",
                "remainingAtEnd=" + sku.remainingStock()
                        + ",lateCancelRestored=" + lateCancelRestored
                        + ",faultRejections=" + faultRejections
                        + ",faultAttributedUndersell=" + faultAttributedUndersell,
                ResolutionStatus.IGNORED, now, now);
    }

    private long sumFaultRejections(Campaign campaign, String skuKey) {
        long sum = 0;
        for (AuditEvent event : auditEventRepository.findByCampaignAndSku(campaign.campaignId(), skuKey)) {
            if (event.eventType() == AuditEventType.LOCAL_FAULT_REJECTION
                    && !event.occurredAt().isBefore(campaign.startTime())
                    && event.occurredAt().isBefore(campaign.endTime())) {
                sum += parseFaultCount(event.detail());
            }
        }
        return sum;
    }

    private static long parseFaultCount(String detail) {
        if (detail == null || detail.isBlank()) {
            return 1L;
        }
        String trimmed = detail.trim();
        if (trimmed.startsWith("count=")) {
            try {
                long parsed = Long.parseLong(trimmed.substring("count=".length()).trim());
                return Math.max(1L, parsed);
            } catch (NumberFormatException ignored) {
                return 1L;
            }
        }
        return 1L;
    }

    private Optional<SkuSnapshot> loadConsistentSnapshot(long campaignId, String skuId) {
        for (int attempt = 0; attempt < SNAPSHOT_STABILIZE_ATTEMPTS; attempt++) {
            Optional<CampaignSku> s1 = campaignRepository.findSku(campaignId, skuId);
            if (s1.isEmpty()) {
                return Optional.empty();
            }
            List<SeckillOrder> orders = orderRepository.findByCampaignAndSku(campaignId, skuId);
            Optional<CampaignSku> s2 = campaignRepository.findSku(campaignId, skuId);
            if (s2.isPresent() && s1.get().version() == s2.get().version()) {
                return Optional.of(new SkuSnapshot(s2.get(), orders));
            }
        }
        return Optional.empty();
    }

    private void recordDiff(
            String batchKey,
            DiffType diffType,
            DiffSeverity severity,
            long campaignId,
            String skuId,
            long orderId,
            String paymentId,
            String expected,
            String actual,
            ResolutionStatus status,
            Instant resolvedAt,
            Instant now) {
        ReconciliationDiff diff = new ReconciliationDiff(
                idGenerator.nextId(), batchKey, ReconciliationDomain.INTERNAL,
                diffType, severity, campaignId, skuId, orderId, paymentId,
                expected, actual, status, resolvedAt, now
        );
        ReconciliationRepository.UpsertResult outcome = reconciliationRepository.upsertDiff(diff, now);
        if (outcome == ReconciliationRepository.UpsertResult.INSERTED
                || outcome == ReconciliationRepository.UpsertResult.ESCALATED) {
            metricsPort.recordReconciliationDiff(
                    ReconciliationDomain.INTERNAL.name().toLowerCase(),
                    diffType.name(),
                    severity.name()
            );
        }
    }
}
