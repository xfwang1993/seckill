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
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Domain 3 external channel inventory reconciliation (US14, T084, AC-27, NFR-4).
 *
 * <p>Auto-replays missing external deductions (I1) idempotently by {@code orderId}; escalates external
 * over/duplicate deductions (I2) at P0 without ever invoking an external stock-increase call (FR-13.5).
 */
public final class ReconcileExternalInventoryUseCase {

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
     * L2 incremental check verifying PAID orders never remain in {@code channel_deduct_status = NONE}.
     */
    public int reconcileIncremental(String batchKey) {
        Instant now = clock.instant();
        int diffs = 0;
        List<SeckillOrder> broken = orderRepository.findPaidWithNoneChannelDeduct(200);
        for (SeckillOrder order : broken) {
            orderRepository.forceMarkChannelDeductPending(order.orderId(), now);
            boolean healed = deductChannelInventoryUseCase.executeForOrder(order.orderId());
            recordDiff(batchKey, DiffType.I1_MISSING_EXTERNAL_DEDUCT, DiffSeverity.P1,
                    order.campaignId(), order.skuId(), order.orderId(),
                    "PAID+PENDING_OR_SUCCEEDED", "PAID+NONE", healed ? ResolutionStatus.AUTO_HEALED : ResolutionStatus.OPEN, healed ? now : null, now);
            diffs++;
        }
        return diffs;
    }

    /**
     * L3 bidirectional ledger diff against external inventory deduction ledger for a campaign.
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
                if (extQty == 0) {
                    if (paid.paidAt().isBefore(start) || paid.paidAt().isAfter(end)) continue;
                    boolean healed;
                    if (paid.channelDeductStatus() == ChannelDeductStatus.SUCCEEDED) {
                        // Our ledger already counted this order. Repair only the absent remote entry.
                        healed = inventorySystemPort.deductChannelInventory(paid.orderId(), paid.campaignId(),
                                paid.skuId(), paid.quantity(), paid.paidAt()).isSuccess();
                    } else {
                        if (paid.channelDeductStatus() == ChannelDeductStatus.NONE) {
                            orderRepository.forceMarkChannelDeductPending(paid.orderId(), now);
                        }
                        healed = deductChannelInventoryUseCase.executeForOrder(paid.orderId());
                    }
                    recordDiff(batchKey, DiffType.I1_MISSING_EXTERNAL_DEDUCT, DiffSeverity.P1,
                            campaign.campaignId(), sku.skuId(), paid.orderId(), "externalQty=1", "externalQty=0",
                            healed ? ResolutionStatus.AUTO_HEALED : ResolutionStatus.OPEN, healed ? now : null, now);
                    diffs++;
                } else if (extQty > 1) {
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
        if (reconciliationRepository.saveIfAbsent(diff)) {
            metricsPort.recordReconciliationDiff(
                    ReconciliationDomain.EXTERNAL_INVENTORY.name().toLowerCase(),
                    diffType.name(),
                    severity.name()
            );
        }
    }
}
