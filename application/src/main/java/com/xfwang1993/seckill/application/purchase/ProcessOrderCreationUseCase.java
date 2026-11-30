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
            BusinessErrorCode postQueueFailure,
            AuditEvent failureAudit,
            boolean firstFailure,
            boolean abortedSubmission
    ) {
        static Tx1Outcome order(SeckillOrder order, boolean newlyCreated, boolean reused) {
            return new Tx1Outcome(order, newlyCreated, reused, null, null, false, false);
        }

        static Tx1Outcome failure(BusinessErrorCode code, AuditEvent event, boolean firstFailure, boolean aborted) {
            return new Tx1Outcome(null, false, false, code, event, firstFailure, aborted);
        }
    }

    public Optional<SeckillOrder> execute(PurchaseQueuePort.OrderCreateMessage message) {
        Objects.requireNonNull(message, "message must not be null");
        BusinessKey businessKey = new BusinessKey(message.userId(), message.campaignId(), message.skuId());
        String reference = Long.toString(message.ticketId());

        // Fast-path idempotent replay checks by ticketId.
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

        Optional<AuditEvent> failed = auditEventRepository.findByBizRefAndType(reference, AuditEventType.POST_QUEUE_FAILED);
        if (failed.isPresent()) {
            handlePersistedFailure(message, businessKey, failed.get(), false);
            return Optional.empty();
        }
        Optional<AuditEvent> linked = auditEventRepository.findByBizRefAndType(reference, AuditEventType.DUPLICATE_TICKET);
        if (linked.isPresent()) {
            Optional<SeckillOrder> original = orderRepository.findById(linked.get().orderId());
            if (original.isPresent()) {
                return Optional.of(completeDuplicateTicket(message, businessKey, original.get()));
            }
        }

        // Local DB Transaction 1 (zero RPC inside): serializes terminal adjudication on seckill_campaign_sku PK lock
        // against SubmitPurchaseUseCase abort fence (T092) and RecoverStaleReservationUseCase (T093), and re-verifies
        // the campaign time window [startTime, endTime) inside the transaction after acquiring the lock (T096).
        Tx1Outcome tx1 = transactionTemplate.executeInTransaction(() -> {
            Optional<SeckillOrder> preLockOrder = orderRepository.findByTicketId(message.ticketId());
            if (preLockOrder.isPresent()) {
                return Tx1Outcome.order(preLockOrder.get(), false, false);
            }
            Optional<Campaign> campaignOpt = campaignRepository.findById(message.campaignId());
            if (campaignOpt.isEmpty()) {
                return persistFailureInTx(message, BusinessErrorCode.ACTIVITY_NOT_FOUND, clock.instant());
            }
            Campaign campaign = campaignOpt.get();
            Optional<CampaignSku> skuOpt = campaign.findSku(message.skuId());
            if (skuOpt.isEmpty()) {
                return persistFailureInTx(message, BusinessErrorCode.SKU_NOT_IN_ACTIVITY, clock.instant());
            }
            CampaignSku sku = skuOpt.get();

            // Acquire PK record lock (X,REC_NOT_GAP) before adjudication; avoid deducting if already outside window.
            boolean deducted = false;
            if (campaign.statusAt(clock.instant()) == CampaignStatus.IN_PROGRESS) {
                deducted = campaignRepository.deductOneStock(message.campaignId(), message.skuId());
            }
            if (!deducted) {
                campaignRepository.lockSkuRow(message.campaignId(), message.skuId());
            }

            // Re-check terminal records under the SKU row lock (T092 / T093).
            Optional<SeckillOrder> recheck = orderRepository.findByTicketId(message.ticketId());
            if (recheck.isPresent()) {
                if (deducted) {
                    campaignRepository.restoreOneStock(message.campaignId(), message.skuId());
                }
                return Tx1Outcome.order(recheck.get(), false, false);
            }
            Optional<AuditEvent> existingFailure = auditEventRepository.findByBizRefAndType(reference, AuditEventType.POST_QUEUE_FAILED);
            if (existingFailure.isPresent()) {
                if (deducted) {
                    campaignRepository.restoreOneStock(message.campaignId(), message.skuId());
                }
                AuditEvent ev = existingFailure.get();
                return Tx1Outcome.failure(parseErrorCode(ev.detail()), ev, false,
                        SubmitPurchaseUseCase.SUBMIT_ABORT_SOURCE.equals(ev.source()));
            }
            Optional<AuditEvent> existingDup = auditEventRepository.findByBizRefAndType(reference, AuditEventType.DUPLICATE_TICKET);
            if (existingDup.isPresent()) {
                Optional<SeckillOrder> orig = orderRepository.findById(existingDup.get().orderId());
                if (orig.isPresent()) {
                    if (deducted) {
                        campaignRepository.restoreOneStock(message.campaignId(), message.skuId());
                    }
                    return Tx1Outcome.order(orig.get(), false, true);
                }
            }

            // T096 / FR-6.9 / BR-1: re-verify processing-time campaign window INSIDE Tx 1 after row lock wait.
            Instant txNow = clock.instant();
            Campaign freshCampaign = campaignRepository.findById(message.campaignId()).orElse(campaign);
            CampaignStatus txStatus = freshCampaign.statusAt(txNow);
            if (txStatus != CampaignStatus.IN_PROGRESS) {
                if (deducted) {
                    campaignRepository.restoreOneStock(message.campaignId(), message.skuId());
                }
                return persistFailureInTx(message, mapStatusFailure(txStatus), txNow);
            }

            if (!deducted) {
                Optional<SeckillOrder> active = orderRepository.findActiveByBusinessKey(
                        message.userId(), message.campaignId(), message.skuId());
                if (active.isPresent()) {
                    return linkDuplicateTicket(message, active.get());
                }
                return persistFailureInTx(message, BusinessErrorCode.OUT_OF_STOCK, txNow);
            }

            return insertCandidateOrderInTx(message, sku, freshCampaign, txNow);
        });

        if (tx1.postQueueFailure() != null) {
            handlePersistedFailure(message, businessKey, tx1.failureAudit(), tx1.firstFailure());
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

    private Tx1Outcome insertCandidateOrderInTx(
            PurchaseQueuePort.OrderCreateMessage message,
            CampaignSku sku,
            Campaign campaign,
            Instant txNow) {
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
            registerStockDeductAudit(candidate, txNow);
            return Tx1Outcome.order(candidate, true, false);
        }
        // Compensate stock within same local transaction on duplicate ticket or uk_active_biz_key hit (T044).
        campaignRepository.restoreOneStock(message.campaignId(), message.skuId());
        if (insertResult == SeckillOrderRepository.InsertResult.DUPLICATE_TICKET) {
            SeckillOrder existing = orderRepository.findByTicketId(message.ticketId()).orElseThrow();
            return Tx1Outcome.order(existing, false, false);
        }
        Optional<SeckillOrder> existingActive = orderRepository.findActiveByBusinessKey(
                message.userId(), message.campaignId(), message.skuId());
        if (existingActive.isPresent()) {
            return linkDuplicateTicket(message, existingActive.get());
        }
        // T129: under READ COMMITTED, the conflicting active order may have canceled right before this lookup.
        // Re-verify time window, re-deduct, and retry insertion once instead of throwing NoSuchElementException.
        Instant retryNow = clock.instant();
        CampaignStatus retryStatus = campaign.statusAt(retryNow);
        if (retryStatus != CampaignStatus.IN_PROGRESS) {
            return persistFailureInTx(message, mapStatusFailure(retryStatus), retryNow);
        }
        if (!campaignRepository.deductOneStock(message.campaignId(), message.skuId())) {
            return persistFailureInTx(message, BusinessErrorCode.OUT_OF_STOCK, retryNow);
        }
        SeckillOrder retryCandidate = SeckillOrder.createPending(
                idGenerator.nextId(), message.ticketId(), message.userId(),
                message.campaignId(), message.skuId(), sku.activityPrice(), retryNow);
        SeckillOrderRepository.InsertResult retryResult = orderRepository.insert(retryCandidate);
        if (retryResult == SeckillOrderRepository.InsertResult.INSERTED) {
            registerStockDeductAudit(retryCandidate, retryNow);
            return Tx1Outcome.order(retryCandidate, true, false);
        }
        campaignRepository.restoreOneStock(message.campaignId(), message.skuId());
        if (retryResult == SeckillOrderRepository.InsertResult.DUPLICATE_TICKET) {
            return Tx1Outcome.order(orderRepository.findByTicketId(message.ticketId()).orElseThrow(), false, false);
        }
        return orderRepository.findActiveByBusinessKey(message.userId(), message.campaignId(), message.skuId())
                .map(active -> linkDuplicateTicket(message, active))
                .orElseGet(() -> persistFailureInTx(message, BusinessErrorCode.OUT_OF_STOCK, clock.instant()));
    }

    private void registerStockDeductAudit(SeckillOrder candidate, Instant txNow) {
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
    }

    private Tx1Outcome persistFailureInTx(PurchaseQueuePort.OrderCreateMessage message, BusinessErrorCode failCode, Instant now) {
        String ref = Long.toString(message.ticketId());
        AuditEvent candidate = new AuditEvent(
                idGenerator.nextId(),
                message.campaignId(),
                message.skuId(),
                0L,
                message.userId(),
                AuditEventType.POST_QUEUE_FAILED,
                0,
                ref,
                failCode.name(),
                "ORDER_CREATE_CONSUMER",
                now
        );
        boolean firstFailure = auditEventRepository.saveIgnore(candidate);
        AuditEvent persisted = firstFailure
                ? candidate
                : auditEventRepository.findByBizRefAndType(ref, AuditEventType.POST_QUEUE_FAILED).orElse(candidate);
        boolean aborted = SubmitPurchaseUseCase.SUBMIT_ABORT_SOURCE.equals(persisted.source());
        return Tx1Outcome.failure(parseErrorCode(persisted.detail()), persisted, firstFailure && !aborted, aborted);
    }

    private Tx1Outcome linkDuplicateTicket(PurchaseQueuePort.OrderCreateMessage message, SeckillOrder original) {
        auditEventRepository.saveIgnore(new AuditEvent(idGenerator.nextId(), original.campaignId(), original.skuId(),
                original.orderId(), original.userId(), AuditEventType.DUPLICATE_TICKET, 0, Long.toString(message.ticketId()),
                Long.toString(original.ticketId()), "ORDER_CREATE_CONSUMER", clock.instant()));
        return Tx1Outcome.order(original, false, true);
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
                    ? orderRepository.findById(order.orderId()).orElseGet(() -> order.withPaymentCreated(payment.paymentId(), payment.createdAt(), now))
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
            Instant now = clock.instant();
            if (order.status() == OrderStatus.PENDING_PAYMENT) {
                userRateLimitPort.markPendingPayment(businessKey, order.ticketId(), order.orderId(), order.paymentId(),
                        order.payExpireTime(), now);
            } else if (order.status() == OrderStatus.PAID) {
                Instant end = campaignRepository.findById(order.campaignId()).map(Campaign::endTime).orElse(now);
                userRateLimitPort.markPaid(businessKey, order.ticketId(), order.orderId(), order.paymentId(), end, now);
            } else if (order.status() == OrderStatus.CANCELED) {
                userRateLimitPort.deleteBusinessKey(businessKey, order.ticketId());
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

    private void handlePersistedFailure(
            PurchaseQueuePort.OrderCreateMessage message,
            BusinessKey businessKey,
            AuditEvent persistedEvent,
            boolean firstFailure) {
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
        if (SubmitPurchaseUseCase.SUBMIT_ABORT_SOURCE.equals(persistedEvent.source())) {
            try {
                ticketCachePort.delete(message.ticketId());
            } catch (RuntimeException ignored) {
                // Best-effort delete for aborted unreturned ticket.
            }
            return;
        }
        // T093 / data-model.md §2.3: both createdAt and finalizedAt derive strictly from persisted AuditEvent.occurredAt.
        BusinessErrorCode failCode = parseErrorCode(persistedEvent.detail());
        Instant occurredAt = persistedEvent.occurredAt();
        PurchaseTicketView failedView = PurchaseTicketView.failed(
                Long.toString(message.ticketId()),
                message.userId(),
                message.campaignId(),
                message.skuId(),
                failCode,
                failCode.defaultMessage(),
                occurredAt,
                occurredAt
        );
        try {
            ticketCachePort.putTerminal(failedView, TERMINAL_TICKET_TTL);
        } catch (RuntimeException ignored) {
            // AuditEvent permanently serves expired lookups.
        }
        if (firstFailure) {
            metricsPort.recordPurchaseFinalized(false);
        }
    }

    private static BusinessErrorCode mapStatusFailure(CampaignStatus status) {
        return switch (status) {
            case CANCELED -> BusinessErrorCode.ACTIVITY_CANCELED;
            case NOT_STARTED -> BusinessErrorCode.ACTIVITY_NOT_STARTED;
            case ENDED, IN_PROGRESS -> BusinessErrorCode.ACTIVITY_ENDED;
        };
    }

    private static BusinessErrorCode parseErrorCode(String detail) {
        if (detail == null || detail.isBlank()) {
            return BusinessErrorCode.ACTIVITY_ENDED;
        }
        try {
            return BusinessErrorCode.valueOf(detail.trim());
        } catch (IllegalArgumentException ex) {
            return BusinessErrorCode.ACTIVITY_ENDED;
        }
    }

    private void emitAuditAsync(AuditEvent event) {
        try {
            orderAsyncEventPort.publishAuditEvent(event);
        } catch (RuntimeException ex) {
            try {
                auditEventRepository.saveIgnore(event);
            } catch (RuntimeException ignored) {
                // ReconcileInternalInventoryUseCase reconstructs missing audit rows.
            }
        }
    }
}
