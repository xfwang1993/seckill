package com.xfwang1993.seckill.application.reconciliation;

import com.xfwang1993.seckill.application.order.DeductChannelInventoryUseCase;
import com.xfwang1993.seckill.application.port.InventorySystemPort;
import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.campaign.CampaignRepository;
import com.xfwang1993.seckill.domain.campaign.CampaignSku;
import com.xfwang1993.seckill.domain.order.ChannelDeductStatus;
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
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Domain 3 external channel inventory reconciliation (US14, T084, T108, T131, AC-27, NFR-4).
 *
 * <p>Auto-replays missing external deductions (I1) idempotently by {@code orderId} updating OPEN -> AUTO_HEALED
 * only upon confirmed deduction; escalates external over/duplicate deductions (I2) at P0 without ever invoking
 * an external stock-increase call (FR-13.5).
 */
public final class ReconcileExternalInventoryUseCase {

    private static final int PAGE_SIZE = 200;
    private static final int MAX_PAGES = 200;

    private final CampaignRepository campaignRepository;
    private final SeckillOrderRepository orderRepository;
    private final InventorySystemPort inventorySystemPort;
    private final DeductChannelInventoryUseCase deductChannelInventoryUseCase;
    private final ReconciliationRepository reconciliationRepository;
    private final PurchaseMetricsPort metricsPort;
    private final IdGenerator idGenerator;
    private final Clock clock;

    public ReconcileExternalInventoryUseCase(
            CampaignRepository campaignRepository,
            SeckillOrderRepository orderRepository,
            InventorySystemPort inventorySystemPort,
            DeductChannelInventoryUseCase deductChannelInventoryUseCase,
            ReconciliationRepository reconciliationRepository,
            PurchaseMetricsPort metricsPort,
            IdGenerator idGenerator,
            Clock clock) {
        this.campaignRepository = Objects.requireNonNull(campaignRepository);
        this.orderRepository = Objects.requireNonNull(orderRepository);
        this.inventorySystemPort = Objects.requireNonNull(inventorySystemPort);
        this.deductChannelInventoryUseCase = Objects.requireNonNull(deductChannelInventoryUseCase);
        this.reconciliationRepository = Objects.requireNonNull(reconciliationRepository);
        this.metricsPort = Objects.requireNonNull(metricsPort);
        this.idGenerator = Objects.requireNonNull(idGenerator);
        this.clock = Objects.requireNonNull(clock);
    }

    /**
     * L2 incremental check: paginated repair of PAID orders stuck in {@code channel_deduct_status = NONE},
     * plus L2 deduction count conservation verification ({@code SUCCEEDED + PENDING == PAID <= total_stock}, T131).
     */
    public int reconcileIncremental(String batchKey) {
        Instant now = clock.instant();
        int diffs = 0;

        // 1. Paginated scan of PAID orders with channel_deduct_status = NONE (T131).
        long afterOrderId = 0L;
        for (int p = 0; p < MAX_PAGES; p++) {
            List<SeckillOrder> broken = orderRepository.findPaidWithNoneChannelDeduct(afterOrderId, PAGE_SIZE);
            if (broken.isEmpty()) {
                break;
            }
            for (SeckillOrder order : broken) {
                orderRepository.forceMarkChannelDeductPending(order.orderId(), now);
                boolean healed = false;
                try {
                    healed = deductChannelInventoryUseCase.executeForOrder(order.orderId());
                } catch (RuntimeException ignored) {
                    // Keep OPEN until next retry succeeds.
                }
                recordDiff(batchKey, DiffType.I1_MISSING_EXTERNAL_DEDUCT, DiffSeverity.P1,
                        order.campaignId(), order.skuId(), order.orderId(),
                        "PAID+PENDING_OR_SUCCEEDED", healed ? "PAID+SUCCEEDED" : "PAID+NONE",
                        healed ? ResolutionStatus.AUTO_HEALED : ResolutionStatus.OPEN,
                        healed ? now : null, now);
                diffs++;
            }
            if (broken.size() < PAGE_SIZE) {
                break;
            }
            afterOrderId = broken.getLast().orderId();
        }

        // 2. L2 count conservation check on active/recently-ended campaigns (T131):
        // COUNT(SUCCEEDED) + COUNT(PENDING) == COUNT(PAID) <= total_stock AND external_deducted_stock <= total_stock.
        Instant recentCutoff = now.minus(Duration.ofHours(24));
        for (Campaign campaign : campaignRepository.findCampaignsActiveOrEndedSince(recentCutoff)) {
            for (CampaignSku sku : campaignRepository.findSkusByCampaignId(campaign.campaignId())) {
                long paidCount = orderRepository.countByCampaignSkuAndStatus(campaign.campaignId(), sku.skuId(), OrderStatus.PAID);
                long succCount = orderRepository.countByCampaignSkuAndChannelDeductStatus(
                        campaign.campaignId(), sku.skuId(), ChannelDeductStatus.SUCCEEDED);
                long pendCount = orderRepository.countByCampaignSkuAndChannelDeductStatus(
                        campaign.campaignId(), sku.skuId(), ChannelDeductStatus.PENDING);
                if (sku.externalDeductedStock() > sku.totalStock() || paidCount > sku.totalStock()) {
                    metricsPort.recordInvariantViolation("external_over_deduct");
                    recordDiff(batchKey, DiffType.I2_EXTERNAL_OVER_OR_DUP_DEDUCT, DiffSeverity.P0,
                            campaign.campaignId(), sku.skuId(), 0L,
                            "externalDeducted<=" + sku.totalStock() + ",paid<=" + sku.totalStock(),
                            "externalDeducted=" + sku.externalDeductedStock() + ",paid=" + paidCount,
                            ResolutionStatus.OPEN, null, now);
                    diffs++;
                } else if (succCount + pendCount < paidCount) {
                    recordDiff(batchKey, DiffType.I1_MISSING_EXTERNAL_DEDUCT, DiffSeverity.P1,
                            campaign.campaignId(), sku.skuId(), 0L,
                            "succeeded+pending==" + paidCount,
                            "succeeded=" + succCount + ",pending=" + pendCount + ",paid=" + paidCount,
                            ResolutionStatus.OPEN, null, now);
                    diffs++;
                } else {
                    reconciliationRepository.markResolved(
                            ReconciliationDomain.EXTERNAL_INVENTORY, DiffType.I1_MISSING_EXTERNAL_DEDUCT,
                            0L, "", campaign.campaignId(), sku.skuId(),
                            "succeeded=" + succCount + ",pending=" + pendCount + ",paid=" + paidCount, now);
                }
            }
        }
        return diffs;
    }

    /**
     * L3 bidirectional ledger diff against external inventory deduction ledger for a campaign (T108, T131).
     */
    public int reconcileCampaignLedger(Campaign campaign, String batchKey, Instant start, Instant end) {
        Instant now = clock.instant();
        int diffs = 0;
        List<CampaignSku> skus = campaignRepository.findSkusByCampaignId(campaign.campaignId());
        for (CampaignSku sku : skus) {
            List<SeckillOrder> paidOrders = orderRepository.findByCampaignAndSku(campaign.campaignId(), sku.skuId()).stream()
                    .filter(o -> o.status() == OrderStatus.PAID)
                    .toList();
            List<InventorySystemPort.ExternalDeductionLedgerItem> externalItems =
                    inventorySystemPort.queryChannelDeductionLedger(campaign.campaignId(), sku.skuId(), start, end);

            Map<Long, Integer> externalQtyByOrder = new HashMap<>();
            int externalTotalQty = 0;
            for (InventorySystemPort.ExternalDeductionLedgerItem item : externalItems) {
                externalQtyByOrder.merge(item.orderId(), item.quantity(), Integer::sum);
                externalTotalQty += item.quantity();
            }

            // I1: Missing external deduction for a local PAID order -> auto-replay idempotently by orderId.
            for (SeckillOrder paid : paidOrders) {
                int extQty = externalQtyByOrder.getOrDefault(paid.orderId(), 0);
                Instant paidTime = paid.paidAt() != null ? paid.paidAt() : paid.createdAt();
                if (extQty == 0) {
                    if (paidTime.isBefore(start) || paidTime.isAfter(end)) {
                        continue;
                    }
                    boolean healed = false;
                    try {
                        if (paid.channelDeductStatus() == ChannelDeductStatus.SUCCEEDED) {
                            healed = inventorySystemPort.deductChannelInventory(paid.orderId(), paid.campaignId(),
                                    paid.skuId(), paid.quantity(), paidTime).isSuccess();
                        } else {
                            if (paid.channelDeductStatus() == ChannelDeductStatus.NONE) {
                                orderRepository.forceMarkChannelDeductPending(paid.orderId(), now);
                            }
                            healed = deductChannelInventoryUseCase.executeForOrder(paid.orderId());
                        }
                    } catch (RuntimeException ignored) {
                        // Keep OPEN until subsequent sweep succeeds.
                    }
                    recordDiff(batchKey, DiffType.I1_MISSING_EXTERNAL_DEDUCT, DiffSeverity.P1,
                            campaign.campaignId(), sku.skuId(), paid.orderId(), "externalQty=1",
                            healed ? "externalQty=1(replayed)" : "externalQty=0",
                            healed ? ResolutionStatus.AUTO_HEALED : ResolutionStatus.OPEN,
                            healed ? now : null, now);
                    diffs++;
                } else if (extQty == 1) {
                    // Close any previously OPEN I1 diff once external ledger confirms deduction (T108).
                    reconciliationRepository.markResolved(
                            ReconciliationDomain.EXTERNAL_INVENTORY, DiffType.I1_MISSING_EXTERNAL_DEDUCT,
                            paid.orderId(), "", campaign.campaignId(), sku.skuId(), "externalQty=1", now);
                } else {
                    // I2: Duplicate deduction on same orderId -> P0 alert, NEVER call external stock increase.
                    metricsPort.recordInvariantViolation("external_over_deduct");
                    recordDiff(batchKey, DiffType.I2_EXTERNAL_OVER_OR_DUP_DEDUCT, DiffSeverity.P0,
                            campaign.campaignId(), sku.skuId(), paid.orderId(),
                            "externalQty=1", "externalQty=" + extQty, ResolutionStatus.OPEN, null, now);
                    diffs++;
                }
            }

            // I2: External deductions for non-PAID orders or total exceeding totalStock -> P0 alert.
            for (Map.Entry<Long, Integer> entry : externalQtyByOrder.entrySet()) {
                boolean isLocalPaid = paidOrders.stream().anyMatch(o -> o.orderId() == entry.getKey());
                if (!isLocalPaid) {
                    metricsPort.recordInvariantViolation("external_over_deduct");
                    recordDiff(batchKey, DiffType.I2_EXTERNAL_OVER_OR_DUP_DEDUCT, DiffSeverity.P0,
                            campaign.campaignId(), sku.skuId(), entry.getKey(),
                            "externalQty=0(not_paid)", "externalQty=" + entry.getValue(),
                            ResolutionStatus.OPEN, null, now);
                    diffs++;
                }
            }
            if (externalTotalQty > sku.totalStock()) {
                metricsPort.recordInvariantViolation("external_over_deduct");
                recordDiff(batchKey, DiffType.I2_EXTERNAL_OVER_OR_DUP_DEDUCT, DiffSeverity.P0,
                        campaign.campaignId(), sku.skuId(), 0L,
                        "externalTotal<=" + sku.totalStock(), "externalTotal=" + externalTotalQty,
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
            long campaignId,
            String skuId,
            long orderId,
            String expected,
            String actual,
            ResolutionStatus status,
            Instant resolvedAt,
            Instant now) {
        ReconciliationDiff diff = new ReconciliationDiff(
                idGenerator.nextId(), batchKey, ReconciliationDomain.EXTERNAL_INVENTORY,
                diffType, severity, campaignId, skuId, orderId, "",
                expected, actual, status, resolvedAt, now
        );
        ReconciliationRepository.UpsertResult outcome = reconciliationRepository.upsertDiff(diff, now);
        if (outcome == ReconciliationRepository.UpsertResult.INSERTED
                || outcome == ReconciliationRepository.UpsertResult.ESCALATED) {
            metricsPort.recordReconciliationDiff(
                    ReconciliationDomain.EXTERNAL_INVENTORY.name().toLowerCase(),
                    diffType.name(),
                    severity.name()
            );
        }
    }
}
