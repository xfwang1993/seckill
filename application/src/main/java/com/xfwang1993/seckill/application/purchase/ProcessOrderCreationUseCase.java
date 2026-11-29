package com.xfwang1993.seckill.application.purchase;

import com.xfwang1993.seckill.application.port.OrderAsyncEventPort;
import com.xfwang1993.seckill.application.port.PaymentGatewayPort;
import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.application.port.PurchaseQueuePort;
import com.xfwang1993.seckill.application.port.QuotaReservationPort;
import com.xfwang1993.seckill.application.port.TicketCachePort;
import com.xfwang1993.seckill.application.port.TransactionTemplatePort;
import com.xfwang1993.seckill.application.port.UserRateLimitPort;
import com.xfwang1993.seckill.domain.audit.AuditEvent;
import com.xfwang1993.seckill.domain.audit.AuditEventRepository;
import com.xfwang1993.seckill.domain.audit.AuditEventType;
import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.campaign.CampaignRepository;
import com.xfwang1993.seckill.domain.campaign.CampaignSku;
import com.xfwang1993.seckill.domain.campaign.CampaignStatus;
import com.xfwang1993.seckill.domain.order.OrderStatus;
import com.xfwang1993.seckill.domain.order.PaymentSyncState;
import com.xfwang1993.seckill.domain.order.SeckillOrder;
import com.xfwang1993.seckill.domain.order.SeckillOrderRepository;
import com.xfwang1993.seckill.domain.purchase.PurchaseTicketView;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.BusinessKey;
import com.xfwang1993.seckill.domain.shared.IdGenerator;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

/**
 * Async winning-order creation consumer use case (US5, US7, US9, T035, T044, T046).
 *
 * <p>Executes local DB Tx 1 (stock deduction + {@code seckill_order} insert) strictly without RPC,
 * then calls {@link PaymentGatewayPort#createPayment} outside DB Tx and writes payment info in DB Tx 2.
 */
public final class ProcessOrderCreationUseCase {

    private static final Duration TERMINAL_TICKET_TTL = Duration.ofMinutes(10);
    private static final Duration INITIAL_PAYMENT_RETRY_DELAY = Duration.ofSeconds(5);

    private final CampaignRepository campaignRepository;
    private final SeckillOrderRepository orderRepository;
    private final AuditEventRepository auditEventRepository;
    private final PaymentGatewayPort paymentGatewayPort;
    private final QuotaReservationPort quotaReservationPort;
    private final UserRateLimitPort userRateLimitPort;
    private final TicketCachePort ticketCachePort;
    private final OrderAsyncEventPort orderAsyncEventPort;
    private final TransactionTemplatePort transactionTemplate;
    private final PurchaseMetricsPort metricsPort;
    private final IdGenerator idGenerator;
    private final Clock clock;

    public ProcessOrderCreationUseCase(
            CampaignRepository campaignRepository,
            SeckillOrderRepository orderRepository,
            AuditEventRepository auditEventRepository,
            PaymentGatewayPort paymentGatewayPort,
            QuotaReservationPort quotaReservationPort,
            UserRateLimitPort userRateLimitPort,
            TicketCachePort ticketCachePort,
            OrderAsyncEventPort orderAsyncEventPort,
            TransactionTemplatePort transactionTemplate,
            PurchaseMetricsPort metricsPort,
            IdGenerator idGenerator,
            Clock clock) {
        this.campaignRepository = Objects.requireNonNull(campaignRepository);
        this.orderRepository = Objects.requireNonNull(orderRepository);
        this.auditEventRepository = Objects.requireNonNull(auditEventRepository);
        this.paymentGatewayPort = Objects.requireNonNull(paymentGatewayPort);
        this.quotaReservationPort = Objects.requireNonNull(quotaReservationPort);
        this.userRateLimitPort = Objects.requireNonNull(userRateLimitPort);
        this.ticketCachePort = Objects.requireNonNull(ticketCachePort);
        this.orderAsyncEventPort = Objects.requireNonNull(orderAsyncEventPort);
        this.transactionTemplate = Objects.requireNonNull(transactionTemplate);
        this.metricsPort = Objects.requireNonNull(metricsPort);
        this.idGenerator = Objects.requireNonNull(idGenerator);
        this.clock = Objects.requireNonNull(clock);
    }

    private record Tx1Outcome(
            SeckillOrder order,
            boolean newlyCreated,
            boolean reusedExistingActive,
            BusinessErrorCode postQueueFailure
    ) {
    }

    public Optional<SeckillOrder> execute(PurchaseQueuePort.OrderCreateMessage message) {
        Objects.requireNonNull(message, "message must not be null");
        BusinessKey businessKey = new BusinessKey(message.userId(), message.campaignId(), message.skuId());

        // Idempotent replay check by ticketId.
        Optional<SeckillOrder> alreadyPersisted = orderRepository.findByTicketId(message.ticketId());
        if (alreadyPersisted.isPresent()) {
            SeckillOrder existing = alreadyPersisted.get();
            if (existing.status() == OrderStatus.PENDING_PAYMENT && existing.paymentId() == null) {
                existing = attemptCreatePaymentOutOfTx(existing, businessKey);
            } else {
                syncRedisAfterOrderReady(existing, businessKey);
            }
            return Optional.of(existing);
        }

        String reference = Long.toString(message.ticketId());
        Optional<AuditEvent> failed = auditEventRepository.findByBizRefAndType(reference, AuditEventType.POST_QUEUE_FAILED);
        if (failed.isPresent()) {
            finalizePostQueueFailure(message, businessKey, BusinessErrorCode.valueOf(failed.get().detail()), failed.get().occurredAt());
            return Optional.empty();
        }
        Optional<AuditEvent> linked = auditEventRepository.findByBizRefAndType(reference, AuditEventType.DUPLICATE_TICKET);
        if (linked.isPresent()) {
            SeckillOrder original = orderRepository.findById(linked.get().orderId()).orElseThrow();
            return Optional.of(completeDuplicateTicket(message, businessKey, original));
        }

        // Re-verify processing-time campaign window [startTime, endTime) (FR-6.9, BR-1).
        Instant now = clock.instant();
        Optional<Campaign> campaignOpt = campaignRepository.findById(message.campaignId());
        if (campaignOpt.isEmpty()) {
            finalizePostQueueFailure(message, businessKey, BusinessErrorCode.ACTIVITY_NOT_FOUND, now);
            return Optional.empty();
        }
        Campaign campaign = campaignOpt.get();
        CampaignStatus status = campaign.statusAt(now);
        if (status != CampaignStatus.IN_PROGRESS) {
            BusinessErrorCode code = switch (status) {
                case CANCELED -> BusinessErrorCode.ACTIVITY_CANCELED;
                case NOT_STARTED -> BusinessErrorCode.ACTIVITY_NOT_STARTED;
                case ENDED -> BusinessErrorCode.ACTIVITY_ENDED;
                default -> BusinessErrorCode.ACTIVITY_ENDED;
            };
            finalizePostQueueFailure(message, businessKey, code, now);
            return Optional.empty();
        }
        Optional<CampaignSku> skuOpt = campaign.findSku(message.skuId());
        if (skuOpt.isEmpty()) {
            finalizePostQueueFailure(message, businessKey, BusinessErrorCode.SKU_NOT_IN_ACTIVITY, now);
            return Optional.empty();
        }
        CampaignSku sku = skuOpt.get();

        // Local DB Transaction 1 (zero RPC inside).
        Tx1Outcome tx1 = transactionTemplate.executeInTransaction(() -> {
            Optional<SeckillOrder> recheck = orderRepository.findByTicketId(message.ticketId());
            if (recheck.isPresent()) {
                return new Tx1Outcome(recheck.get(), false, false, null);
            }
            boolean deducted = campaignRepository.deductOneStock(message.campaignId(), message.skuId());
            if (!deducted) {
                // UPDATE may have waited behind another consumer that committed the last unit of this SKU.
                Optional<SeckillOrder> winner = orderRepository.findByTicketId(message.ticketId());
                if (winner.isPresent()) return new Tx1Outcome(winner.get(), false, false, null);
                return orderRepository.findActiveByBusinessKey(message.userId(), message.campaignId(), message.skuId())
                        .map(original -> linkDuplicateTicket(message, original))
                        .orElseGet(() -> new Tx1Outcome(null, false, false, BusinessErrorCode.OUT_OF_STOCK));
            }
            Instant txNow = clock.instant();
            SeckillOrder candidate = SeckillOrder.createPending(
                    idGenerator.nextId(),
                    message.ticketId(),
                    message.userId(),
                    message.campaignId(),
                    message.skuId(),
                    sku.activityPrice(),
                    txNow
            );
            SeckillOrderRepository.InsertResult insertResult = orderRepository.insert(candidate);
            if (insertResult == SeckillOrderRepository.InsertResult.INSERTED) {
                transactionTemplate.registerAfterCommit(() -> emitAuditAsync(new AuditEvent(
                        idGenerator.nextId(),
                        candidate.campaignId(),
                        candidate.skuId(),
                        candidate.orderId(),
                        candidate.userId(),
                        AuditEventType.STOCK_DEDUCT,
                        -1,
                        Long.toString(candidate.ticketId()),
                        "ORDER_CREATED",
                        "ORDER_CREATE_CONSUMER",
                        txNow
                )));
                return new Tx1Outcome(candidate, true, false, null);
            }
            // Compensate stock within same local transaction on duplicate ticket or uk_active_biz_key hit (T044).
            campaignRepository.restoreOneStock(message.campaignId(), message.skuId());
            if (insertResult == SeckillOrderRepository.InsertResult.DUPLICATE_TICKET) {
                SeckillOrder existing = orderRepository.findByTicketId(message.ticketId()).orElseThrow();
                return new Tx1Outcome(existing, false, false, null);
            }
            SeckillOrder existingActive = orderRepository.findActiveByBusinessKey(
                    message.userId(), message.campaignId(), message.skuId()).orElseThrow();
            return linkDuplicateTicket(message, existingActive);
        });

        if (tx1.postQueueFailure() != null) {
            finalizePostQueueFailure(message, businessKey, tx1.postQueueFailure(), clock.instant());
            return Optional.empty();
        }

        if (tx1.reusedExistingActive()) {
            return Optional.of(completeDuplicateTicket(message, businessKey, tx1.order()));
        }

        SeckillOrder createdOrder = tx1.order();
        if (tx1.newlyCreated()) {
            metricsPort.recordPurchaseFinalized(true);
        }

        // Out-of-transaction payment creation (T046, FR-9.1, FR-9.2).
        SeckillOrder finalOrder = attemptCreatePaymentOutOfTx(createdOrder, businessKey);
        return Optional.of(finalOrder);
    }

    private Tx1Outcome linkDuplicateTicket(PurchaseQueuePort.OrderCreateMessage message, SeckillOrder original) {
        auditEventRepository.saveIgnore(new AuditEvent(idGenerator.nextId(), original.campaignId(), original.skuId(),
                original.orderId(), original.userId(), AuditEventType.DUPLICATE_TICKET, 0, Long.toString(message.ticketId()),
                Long.toString(original.ticketId()), "ORDER_CREATE_CONSUMER", clock.instant()));
        return new Tx1Outcome(original, false, true, null);
    }

    private SeckillOrder completeDuplicateTicket(PurchaseQueuePort.OrderCreateMessage message, BusinessKey key, SeckillOrder original) {
        quotaReservationPort.rollbackReservation(message.campaignId(), message.skuId(), message.ticketId());
        if (original.status() == OrderStatus.CANCELED) {
            userRateLimitPort.releaseQueuedHold(key, message.ticketId());
        } else {
            userRateLimitPort.rebindQueuedHold(key, message.ticketId(), original.ticketId());
            syncRedisAfterOrderReady(original, key);
        }
        Instant finalized = original.paymentCreatedAt() != null ? original.paymentCreatedAt() : original.createdAt();
        ticketCachePort.putTerminal(PurchaseTicketView.succeeded(message.ticketId(), original.userId(), original.campaignId(),
                original.skuId(), original.orderId(), original.paymentId(), original.status(),
                original.createdAt(), finalized), TERMINAL_TICKET_TTL);
        return original;
    }

    private SeckillOrder attemptCreatePaymentOutOfTx(SeckillOrder order, BusinessKey businessKey) {
        if (order.paymentId() != null || order.status() != OrderStatus.PENDING_PAYMENT
                || order.paymentSyncState() != PaymentSyncState.PENDING || order.isPayExpiredAt(clock.instant())) {
            syncRedisAfterOrderReady(order, businessKey);
            return order;
        }
        if (!transactionTemplate.executeInTransaction(() -> orderRepository.markPaymentRpcAmbiguous(order.orderId(), clock.instant()))) {
            SeckillOrder latest = orderRepository.findById(order.orderId()).orElse(order);
            syncRedisAfterOrderReady(latest, businessKey);
            return latest;
        }
        try {
            PaymentGatewayPort.CreatePaymentResult payment = paymentGatewayPort.createPayment(
                    order.orderId(), order.userId(), order.skuId(), SeckillOrder.FIXED_QUANTITY);
            Instant now = clock.instant();
            Instant expireTime = payment.createdAt().plus(SeckillOrder.PAYMENT_WINDOW);
            boolean updated = transactionTemplate.executeInTransaction(() ->
                    orderRepository.markPaymentCreated(order.orderId(), payment.paymentId(), payment.createdAt(), expireTime, now));
            SeckillOrder refreshed = updated
                    ? order.withPaymentCreated(payment.paymentId(), payment.createdAt(), now)
                    : orderRepository.findById(order.orderId()).orElse(order);
            syncRedisAfterOrderReady(refreshed, businessKey);
            return refreshed;
        } catch (RuntimeException ex) {
            // The pre-RPC intent remains durable if the gateway result or the local write was lost.
            SeckillOrder ambiguousOrder = orderRepository.findById(order.orderId())
                    .orElseGet(() -> order.withPaymentRpcAmbiguous(clock.instant()));
            syncRedisAfterOrderReady(ambiguousOrder, businessKey);
            try {
                orderAsyncEventPort.publishPaymentCreate(order.orderId(), INITIAL_PAYMENT_RETRY_DELAY);
            } catch (RuntimeException ignored) {
                // Sparse scan (seckill_order_async_compensate) guarantees convergence when MQ is down.
            }
            return ambiguousOrder;
        }
    }

    private void syncRedisAfterOrderReady(SeckillOrder order, BusinessKey businessKey) {
        Instant finalizedAt = order.paymentCreatedAt() != null ? order.paymentCreatedAt() : order.createdAt();
        try {
            ticketCachePort.putTerminal(PurchaseTicketView.succeeded(
                    order.ticketId(),
                    order.userId(),
                    order.campaignId(),
                    order.skuId(),
                    order.orderId(),
                    order.paymentId(),
                    order.status(),
                    order.createdAt(),
                    finalizedAt
            ), TERMINAL_TICKET_TTL);
        } catch (RuntimeException ignored) {
            // MySQL seckill_order(ticket_id UNIQUE) permanently serves fallback queries.
        }
        try {
            if (order.status() == OrderStatus.PENDING_PAYMENT) {
                userRateLimitPort.markPendingPayment(businessKey, order.ticketId(), order.orderId(), order.paymentId());
            } else if (order.status() == OrderStatus.PAID) {
                Instant now = clock.instant();
                Instant end = campaignRepository.findById(order.campaignId()).map(Campaign::endTime).orElse(now);
                userRateLimitPort.markPaid(businessKey, order.ticketId(), order.orderId(), order.paymentId(), end, now);
            }
        } catch (RuntimeException ignored) {
            // Safe best-effort refresh.
        }
        try {
            quotaReservationPort.removeReservation(order.campaignId(), order.skuId(), order.ticketId());
        } catch (RuntimeException ignored) {
            // ReservationRecoveryJob cleans up any leftover reservation entry.
        }
    }

    private void finalizePostQueueFailure(
            PurchaseQueuePort.OrderCreateMessage message,
            BusinessKey businessKey,
            BusinessErrorCode failCode,
            Instant now) {
        // Persist synchronously into audit table so expired Redis lookup permanently returns FAILED (FR-7.4).
        boolean firstFailure = auditEventRepository.saveIgnore(new AuditEvent(
                idGenerator.nextId(),
                message.campaignId(),
                message.skuId(),
                0L,
                message.userId(),
                AuditEventType.POST_QUEUE_FAILED,
                0,
                Long.toString(message.ticketId()),
                failCode.name(),
                "ORDER_CREATE_CONSUMER",
                now
        ));
        try {
            quotaReservationPort.rollbackReservation(message.campaignId(), message.skuId(), message.ticketId());
        } catch (RuntimeException ignored) {
            // Best-effort rollback.
        }
        try {
            userRateLimitPort.releaseQueuedHold(businessKey, message.ticketId());
        } catch (RuntimeException ignored) {
            // Best-effort release.
        }
        PurchaseTicketView failedView = PurchaseTicketView.failed(
                Long.toString(message.ticketId()),
                message.userId(),
                message.campaignId(),
                message.skuId(),
                failCode,
                failCode.defaultMessage(),
                message.acceptedAt(),
                now
        );
        try {
            ticketCachePort.putTerminal(failedView, TERMINAL_TICKET_TTL);
        } catch (RuntimeException ignored) {
            // AuditEvent permanently serves expired lookups.
        }
        if (firstFailure) metricsPort.recordPurchaseFinalized(false);
    }

    private void emitAuditAsync(AuditEvent event) {
        try {
            orderAsyncEventPort.publishAuditEvent(event);
        } catch (RuntimeException ex) {
            auditEventRepository.saveIgnore(event);
        }
    }
}
