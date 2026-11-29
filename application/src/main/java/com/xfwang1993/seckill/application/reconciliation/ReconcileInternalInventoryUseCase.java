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
import com.xfwang1993.seckill.domain.order.OrderStatus;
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
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.OptionalInt;

/**
 * Domain 1 internal consistency reconciliation (Redis vs MySQL stock/orders/audit conservation, US14, T082).
 */
public final class ReconcileInternalInventoryUseCase {

    private final CampaignRepository campaignRepository;
    private final SeckillOrderRepository orderRepository;
    private final AuditEventRepository auditEventRepository;
    private final QuotaReservationPort quotaReservationPort;
    private final ReconciliationRepository reconciliationRepository;
    private final PurchaseMetricsPort metricsPort;
    private final IdGenerator idGenerator;
    private final Clock clock;

    public ReconcileInternalInventoryUseCase(
            CampaignRepository campaignRepository,
            SeckillOrderRepository orderRepository,
            AuditEventRepository auditEventRepository,
            QuotaReservationPort quotaReservationPort,
            ReconciliationRepository reconciliationRepository,
            PurchaseMetricsPort metricsPort,
            IdGenerator idGenerator,
            Clock clock) {
        this.campaignRepository = Objects.requireNonNull(campaignRepository);
        this.orderRepository = Objects.requireNonNull(orderRepository);
        this.auditEventRepository = Objects.requireNonNull(auditEventRepository);
        this.quotaReservationPort = Objects.requireNonNull(quotaReservationPort);
        this.reconciliationRepository = Objects.requireNonNull(reconciliationRepository);
        this.metricsPort = Objects.requireNonNull(metricsPort);
        this.idGenerator = Objects.requireNonNull(idGenerator);
        this.clock = Objects.requireNonNull(clock);
    }

    public int reconcileAll(String batchKey) {
        int diffs = 0;
        for (Campaign campaign : campaignRepository.findAll()) {
            diffs += reconcileCampaign(campaign, batchKey);
        }
        return diffs;
    }

    public int reconcileCampaign(Campaign campaign, String batchKey) {
        Instant now = clock.instant();
        int diffs = 0;
        List<CampaignSku> skus = campaignRepository.findSkusByCampaignId(campaign.campaignId());
        for (CampaignSku sku : skus) {
            long paidOrders = orderRepository.countByCampaignSkuAndStatus(campaign.campaignId(), sku.skuId(), OrderStatus.PAID);
            long pendingOrders = orderRepository.countByCampaignSkuAndStatus(campaign.campaignId(), sku.skuId(), OrderStatus.PENDING_PAYMENT);

            // 1. Verify four-term conservation & order counts (NFR-4, NFR-12).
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

            // 2. Compare Redis stock + |resv| against MySQL remaining_stock.
            OptionalInt redisStockOpt = quotaReservationPort.getCurrentStock(campaign.campaignId(), sku.skuId());
            if (redisStockOpt.isPresent()) {
                int inFlight = quotaReservationPort.countInFlightReservations(campaign.campaignId(), sku.skuId());
                int redisTotal = redisStockOpt.getAsInt() + inFlight;
                if (redisTotal != sku.remainingStock()) {
                    // Re-read the DB after the Redis observation; writes may have landed since the original scan.
                    int remaining = campaignRepository.findSku(campaign.campaignId(), sku.skuId())
                            .orElseThrow().remainingStock();
                    if (quotaReservationPort.reconcileStock(campaign.campaignId(), sku.skuId(),
                            redisStockOpt.getAsInt(), inFlight, remaining)) {
                        recordDiff(batchKey, DiffType.INTERNAL_STOCK_DRIFT,
                                redisTotal > remaining ? DiffSeverity.P1 : DiffSeverity.P2,
                                campaign.campaignId(), sku.skuId(), 0L, "",
                                "mysqlRemaining=" + remaining, "redisStock=" + redisStockOpt.getAsInt() + ",inFlight=" + inFlight,
                                ResolutionStatus.AUTO_HEALED, now, now);
                        diffs++;
                    }
                }
            }

            // 3. Rebuild any lost async audit trail rows from authoritative seckill_order.
            for (SeckillOrder order : orderRepository.findByCampaignAndSku(campaign.campaignId(), sku.skuId())) {
                if (!auditEventRepository.existsByOrderAndType(order.orderId(), AuditEventType.STOCK_DEDUCT)) {
                    auditEventRepository.saveIgnore(new AuditEvent(
                            idGenerator.nextId(), order.campaignId(), order.skuId(), order.orderId(), order.userId(),
                            AuditEventType.STOCK_DEDUCT, -1, Long.toString(order.ticketId()),
                            "REBUILT_BY_RECONCILE", "INTERNAL_RECONCILE", order.createdAt()
                    ));
                }
            }

            // 4. Attribute local-fault undersell when campaign ended with leftover stock (NFR-5 ③ / AC-19 #4).
            if (campaign.statusAt(now) == CampaignStatus.ENDED
                    && sku.remainingStock() > 0
                    && auditEventRepository.findByCampaignAndSku(campaign.campaignId(), sku.skuId()).stream()
                        .anyMatch(event -> event.eventType() == AuditEventType.LOCAL_FAULT_REJECTION
                                && !event.occurredAt().isBefore(campaign.startTime())
                                && event.occurredAt().isBefore(campaign.endTime()))) {
                recordDiff(batchKey, DiffType.LOCAL_FAULT_UNDERSELL, DiffSeverity.INFO,
                        campaign.campaignId(), sku.skuId(), 0L, "",
                        "remainingAtEnd=0",
                        "remainingAtEnd=" + sku.remainingStock() + ",localFaultRejectionObserved=true",
                        ResolutionStatus.IGNORED, now, now);
            }
        }
        return diffs;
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
        if (reconciliationRepository.saveIfAbsent(diff)) {
            metricsPort.recordReconciliationDiff(
                    ReconciliationDomain.INTERNAL.name().toLowerCase(),
                    diffType.name(),
                    severity.name()
            );
        }
    }
}
