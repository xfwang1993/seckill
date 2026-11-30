package com.xfwang1993.seckill.application.order;

import com.xfwang1993.seckill.application.port.InventorySystemPort;
import com.xfwang1993.seckill.application.port.OrderAsyncEventPort;
import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.application.port.TransactionTemplatePort;
import com.xfwang1993.seckill.domain.audit.AuditEvent;
import com.xfwang1993.seckill.domain.audit.AuditEventRepository;
import com.xfwang1993.seckill.domain.audit.AuditEventType;
import com.xfwang1993.seckill.domain.campaign.CampaignRepository;
import com.xfwang1993.seckill.domain.order.ChannelDeductStatus;
import com.xfwang1993.seckill.domain.order.OrderStatus;
import com.xfwang1993.seckill.domain.order.SeckillOrder;
import com.xfwang1993.seckill.domain.order.SeckillOrderRepository;
import com.xfwang1993.seckill.domain.reconciliation.DiffSeverity;
import com.xfwang1993.seckill.domain.reconciliation.DiffType;
import com.xfwang1993.seckill.domain.reconciliation.ReconciliationDomain;
import com.xfwang1993.seckill.domain.shared.IdGenerator;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

/**
 * Offline channel inventory deduction use case triggered strictly AFTER an order reaches {@code PAID}
 * (US12, FR-10.9, AC-27, F6).
 *
 * <p>Uses {@code idempotencyKey = orderId} externally and local CAS {@code PENDING -> SUCCEEDED} guarding
 * {@code external_deducted_stock < total_stock} internally. Never rolls back a paid order on failure.
 */
public final class DeductChannelInventoryUseCase {

    private static final Duration SUSTAINED_FAILURE_ALERT_THRESHOLD = Duration.ofSeconds(60);

    private final SeckillOrderRepository orderRepository;
    private final CampaignRepository campaignRepository;
    private final AuditEventRepository auditEventRepository;
    private final InventorySystemPort inventorySystemPort;
    private final OrderAsyncEventPort orderAsyncEventPort;
    private final TransactionTemplatePort transactionTemplate;
    private final PurchaseMetricsPort metricsPort;
    private final IdGenerator idGenerator;
    private final Clock clock;

    public DeductChannelInventoryUseCase(
            SeckillOrderRepository orderRepository,
            CampaignRepository campaignRepository,
            AuditEventRepository auditEventRepository,
            InventorySystemPort inventorySystemPort,
            OrderAsyncEventPort orderAsyncEventPort,
            TransactionTemplatePort transactionTemplate,
            PurchaseMetricsPort metricsPort,
            IdGenerator idGenerator,
            Clock clock) {
        this.orderRepository = Objects.requireNonNull(orderRepository);
        this.campaignRepository = Objects.requireNonNull(campaignRepository);
        this.auditEventRepository = Objects.requireNonNull(auditEventRepository);
        this.inventorySystemPort = Objects.requireNonNull(inventorySystemPort);
        this.orderAsyncEventPort = Objects.requireNonNull(orderAsyncEventPort);
        this.transactionTemplate = Objects.requireNonNull(transactionTemplate);
        this.metricsPort = Objects.requireNonNull(metricsPort);
        this.idGenerator = Objects.requireNonNull(idGenerator);
        this.clock = Objects.requireNonNull(clock);
    }

    /**
     * @return true if deduction succeeded or was pruned/already completed; false if retry is needed
     */
    public boolean executeForOrder(long orderId) {
        Optional<SeckillOrder> orderOpt = orderRepository.findById(orderId);
        if (orderOpt.isEmpty()) {
            return true;
        }
        SeckillOrder order = orderOpt.get();
        // Gap #4 live-state pruning: NEVER deduct non-PAID orders or re-deduct SUCCEEDED orders.
        if (order.status() != OrderStatus.PAID || order.channelDeductStatus() != ChannelDeductStatus.PENDING) {
            return true;
        }

        Instant paidAt = order.paidAt() != null ? order.paidAt() : order.createdAt();
        Instant now = clock.instant();
        try {
            InventorySystemPort.DeductChannelResult result = inventorySystemPort.deductChannelInventory(
                    order.orderId(), order.campaignId(), order.skuId(), SeckillOrder.FIXED_QUANTITY, paidAt);
            if (result.isSuccess()) {
                transactionTemplate.executeInTransactionWithoutResult(() -> {
                    boolean won = orderRepository.casMarkChannelDeductSucceeded(order.orderId(), now);
                    if (won) {
                        boolean incOk = campaignRepository.incrementExternalDeductedStock(order.campaignId(), order.skuId());
                        if (!incOk) {
                            metricsPort.recordInvariantViolation("external_over_deduct");
                        }
                        transactionTemplate.registerAfterCommit(() -> emitAudit(order, result.externalDeductId(), now));
                    }
                });
                return true;
            }
            if (result != null && result.status() == InventorySystemPort.DeductStatus.INSUFFICIENT) {
                // T135 (contracts/grpc-outbound.proto:84): INSUFFICIENT triggers IMMEDIATE P1 alert without 60s wait.
                metricsPort.recordReconciliationDiff(
                        ReconciliationDomain.EXTERNAL_INVENTORY.name().toLowerCase(),
                        DiffType.I1_MISSING_EXTERNAL_DEDUCT.name(),
                        DiffSeverity.P1.name()
                );
                transactionTemplate.executeInTransactionWithoutResult(() ->
                        orderRepository.touchUpdatedAt(order.orderId(), now));
                return false;
            }
            handleFailureCooldownAndAlert(order, paidAt, now);
            return false;
        } catch (RuntimeException ex) {
            handleFailureCooldownAndAlert(order, paidAt, now);
            return false;
        }
    }

    private void handleFailureCooldownAndAlert(SeckillOrder order, Instant immutablePaidAt, Instant now) {
        transactionTemplate.executeInTransactionWithoutResult(() ->
                orderRepository.touchUpdatedAt(order.orderId(), now));
        // F6: Anchor >60s sustained-failure alert on immutable paid_at, NEVER on updated_at.
        if (!Duration.between(immutablePaidAt, now).minus(SUSTAINED_FAILURE_ALERT_THRESHOLD).isNegative()) {
            metricsPort.recordReconciliationDiff(
                    ReconciliationDomain.EXTERNAL_INVENTORY.name().toLowerCase(),
                    DiffType.I1_MISSING_EXTERNAL_DEDUCT.name(),
                    DiffSeverity.P1.name()
            );
        }
    }

    private void emitAudit(SeckillOrder order, String externalDeductId, Instant now) {
        String bizRef = (externalDeductId != null && !externalDeductId.isBlank())
                ? externalDeductId : Long.toString(order.orderId());
        AuditEvent event = new AuditEvent(
                idGenerator.nextId(), order.campaignId(), order.skuId(), order.orderId(), order.userId(),
                AuditEventType.EXTERNAL_DEDUCT, 0, bizRef, "EXTERNAL_CHANNEL_DEDUCTED", "CHANNEL_DEDUCT_CONSUMER", now
        );
        try {
            orderAsyncEventPort.publishAuditEvent(event);
        } catch (RuntimeException ex) {
            auditEventRepository.saveIgnore(event);
        }
    }
}
