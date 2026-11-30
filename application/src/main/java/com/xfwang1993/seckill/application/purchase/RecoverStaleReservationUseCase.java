package com.xfwang1993.seckill.application.purchase;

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
import com.xfwang1993.seckill.domain.campaign.CampaignStatus;
import com.xfwang1993.seckill.domain.order.OrderStatus;
import com.xfwang1993.seckill.domain.order.SeckillOrder;
import com.xfwang1993.seckill.domain.order.SeckillOrderRepository;
import com.xfwang1993.seckill.domain.purchase.PurchaseTicketView;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.BusinessKey;
import com.xfwang1993.seckill.domain.shared.IdGenerator;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Crash-recovery use case reclaiming stale {@code seckill:resv} reservations older than 5s
 * after {@code kill -9} or MQ interruption (US14, T080, T093, NFR-8, AC-5).
 *
 * <p>Unifies terminal adjudication with {@link ProcessOrderCreationUseCase} via the same
 * {@code seckill_campaign_sku} row lock inside a DB transaction, recognizing {@code seckill_order},
 * {@code DUPLICATE_TICKET}, and {@code POST_QUEUE_FAILED} so a ticket can never flip between
 * {@code SUCCEEDED} and {@code FAILED}.
 */
public final class RecoverStaleReservationUseCase {

    private static final Duration STALE_THRESHOLD = Duration.ofSeconds(5);
    private static final Duration TERMINAL_TICKET_TTL = Duration.ofMinutes(10);

    private final QuotaReservationPort quotaReservationPort;
    private final SeckillOrderRepository orderRepository;
    private final CampaignRepository campaignRepository;
    private final AuditEventRepository auditEventRepository;
    private final TicketCachePort ticketCachePort;
    private final UserRateLimitPort userRateLimitPort;
    private final PurchaseQueuePort purchaseQueuePort;
    private final TransactionTemplatePort transactionTemplate;
    private final PurchaseMetricsPort metricsPort;
    private final IdGenerator idGenerator;
    private final Clock clock;

    public RecoverStaleReservationUseCase(
            QuotaReservationPort quotaReservationPort,
            SeckillOrderRepository orderRepository,
            CampaignRepository campaignRepository,
            AuditEventRepository auditEventRepository,
            TicketCachePort ticketCachePort,
            UserRateLimitPort userRateLimitPort,
            PurchaseQueuePort purchaseQueuePort,
            TransactionTemplatePort transactionTemplate,
            PurchaseMetricsPort metricsPort,
            IdGenerator idGenerator,
            Clock clock) {
        this.quotaReservationPort = Objects.requireNonNull(quotaReservationPort);
        this.orderRepository = Objects.requireNonNull(orderRepository);
        this.campaignRepository = Objects.requireNonNull(campaignRepository);
        this.auditEventRepository = Objects.requireNonNull(auditEventRepository);
        this.ticketCachePort = Objects.requireNonNull(ticketCachePort);
        this.userRateLimitPort = Objects.requireNonNull(userRateLimitPort);
        this.purchaseQueuePort = Objects.requireNonNull(purchaseQueuePort);
        this.transactionTemplate = Objects.requireNonNull(transactionTemplate);
        this.metricsPort = Objects.requireNonNull(metricsPort);
        this.idGenerator = Objects.requireNonNull(idGenerator);
        this.clock = Objects.requireNonNull(clock);
    }

    private enum DecisionKind {
        ORDER_EXISTS,
        DUPLICATE_LINKED,
        REENQUEUE,
        FAILED
    }

    private record RecoveryDecision(
            DecisionKind kind,
            SeckillOrder order,
            Campaign campaign,
            AuditEvent failureAudit,
            boolean firstFailure
    ) {
    }

    public int execute() {
        Instant now = clock.instant();
        List<QuotaReservationPort.StaleReservation> staleList =
                quotaReservationPort.findStaleReservations(now.minus(STALE_THRESHOLD));
        metricsPort.updateBacklogGauge("reservation_stale", staleList.size());

        int handled = 0;
        for (QuotaReservationPort.StaleReservation resv : staleList) {
            BusinessKey key = new BusinessKey(resv.userId(), resv.campaignId(), resv.skuId());
            if (recoverSingle(resv, key, now)) {
                handled++;
            }
        }
        return handled;
    }

    private boolean recoverSingle(QuotaReservationPort.StaleReservation resv, BusinessKey key, Instant now) {
        String ref = Long.toString(resv.ticketId());

        // Fast-path checks before taking DB lock.
        Optional<SeckillOrder> existingOrder = orderRepository.findByTicketId(resv.ticketId());
        if (existingOrder.isPresent()) {
            healExistingOrder(resv, key, existingOrder.get(), false, now);
            return true;
        }
        Optional<AuditEvent> linkedDup = auditEventRepository.findByBizRefAndType(ref, AuditEventType.DUPLICATE_TICKET);
        if (linkedDup.isPresent()) {
            Optional<SeckillOrder> original = orderRepository.findById(linkedDup.get().orderId());
            if (original.isPresent()) {
                healExistingOrder(resv, key, original.get(), true, now);
                return true;
            }
        }
        Optional<AuditEvent> existingFailure = auditEventRepository.findByBizRefAndType(ref, AuditEventType.POST_QUEUE_FAILED);
        if (existingFailure.isPresent()) {
            applyPersistedFailure(resv, key, existingFailure.get(), false);
            return true;
        }

        Optional<Campaign> campaignOpt = campaignRepository.findById(resv.campaignId());
        if (campaignOpt.isPresent()
                && campaignOpt.get().statusAt(now) == CampaignStatus.IN_PROGRESS
                && campaignOpt.get().findSku(resv.skuId()).isPresent()) {
            reEnqueue(resv);
            return true;
        }

        // Non-active campaign / missing SKU: adjudicate inside DB Tx serialized on SKU row lock (T093).
        RecoveryDecision decision = transactionTemplate.executeInTransaction(() -> {
            campaignRepository.lockSkuRow(resv.campaignId(), resv.skuId());

            Optional<SeckillOrder> orderInTx = orderRepository.findByTicketId(resv.ticketId());
            if (orderInTx.isPresent()) {
                return new RecoveryDecision(DecisionKind.ORDER_EXISTS, orderInTx.get(), null, null, false);
            }
            Optional<AuditEvent> dupInTx = auditEventRepository.findByBizRefAndType(ref, AuditEventType.DUPLICATE_TICKET);
            if (dupInTx.isPresent()) {
                Optional<SeckillOrder> orig = orderRepository.findById(dupInTx.get().orderId());
                if (orig.isPresent()) {
                    return new RecoveryDecision(DecisionKind.DUPLICATE_LINKED, orig.get(), null, null, false);
                }
            }
            Optional<AuditEvent> failInTx = auditEventRepository.findByBizRefAndType(ref, AuditEventType.POST_QUEUE_FAILED);
            if (failInTx.isPresent()) {
                return new RecoveryDecision(DecisionKind.FAILED, null, null, failInTx.get(), false);
            }

            Instant txNow = clock.instant();
            Optional<Campaign> freshCamp = campaignRepository.findById(resv.campaignId());
            BusinessErrorCode code;
            if (freshCamp.isEmpty()) {
                code = BusinessErrorCode.ACTIVITY_NOT_FOUND;
            } else {
                Campaign c = freshCamp.get();
                CampaignStatus status = c.statusAt(txNow);
                if (status == CampaignStatus.IN_PROGRESS) {
                    if (c.findSku(resv.skuId()).isPresent()) {
                        return new RecoveryDecision(DecisionKind.REENQUEUE, null, c, null, false);
                    }
                    code = BusinessErrorCode.SKU_NOT_IN_ACTIVITY;
                } else {
                    code = switch (status) {
                        case CANCELED -> BusinessErrorCode.ACTIVITY_CANCELED;
                        case NOT_STARTED -> BusinessErrorCode.ACTIVITY_NOT_STARTED;
                        case ENDED, IN_PROGRESS -> BusinessErrorCode.ACTIVITY_ENDED;
                    };
                }
            }
            AuditEvent candidate = new AuditEvent(
                    idGenerator.nextId(),
                    resv.campaignId(),
                    resv.skuId(),
                    0L,
                    resv.userId(),
                    AuditEventType.POST_QUEUE_FAILED,
                    0,
                    ref,
                    code.name(),
                    "RESERVATION_RECOVERY",
                    txNow
            );
            boolean firstFailure = auditEventRepository.saveIgnore(candidate);
            AuditEvent persisted = firstFailure
                    ? candidate
                    : auditEventRepository.findByBizRefAndType(ref, AuditEventType.POST_QUEUE_FAILED).orElse(candidate);
            boolean aborted = SubmitPurchaseUseCase.SUBMIT_ABORT_SOURCE.equals(persisted.source());
            return new RecoveryDecision(DecisionKind.FAILED, null, null, persisted, firstFailure && !aborted);
        });

        switch (decision.kind()) {
            case ORDER_EXISTS -> healExistingOrder(resv, key, decision.order(), false, clock.instant());
            case DUPLICATE_LINKED -> healExistingOrder(resv, key, decision.order(), true, clock.instant());
            case REENQUEUE -> reEnqueue(resv);
            case FAILED -> applyPersistedFailure(resv, key, decision.failureAudit(), decision.firstFailure());
        }
        return true;
    }

    private void reEnqueue(QuotaReservationPort.StaleReservation resv) {
        purchaseQueuePort.publishOrderCreateSync(new PurchaseQueuePort.OrderCreateMessage(
                resv.ticketId(), resv.userId(), resv.campaignId(), resv.skuId(),
                resv.reservedAt(), "recovery-" + resv.ticketId()
        ));
    }

    private void healExistingOrder(
            QuotaReservationPort.StaleReservation resv,
            BusinessKey key,
            SeckillOrder order,
            boolean isDuplicateTicket,
            Instant now) {
        Instant finAt = order.paymentCreatedAt() != null ? order.paymentCreatedAt() : order.createdAt();
        ticketCachePort.putTerminal(PurchaseTicketView.succeeded(
                resv.ticketId(), order.userId(), order.campaignId(), order.skuId(),
                order.orderId(), order.paymentId(), order.status(),
                order.createdAt(), finAt
        ), TERMINAL_TICKET_TTL);

        if (order.status() == OrderStatus.PENDING_PAYMENT) {
            if (isDuplicateTicket) {
                userRateLimitPort.rebindQueuedHold(key, resv.ticketId(), order.ticketId());
            }
            userRateLimitPort.markPendingPayment(key, order.ticketId(), order.orderId(), order.paymentId(),
                    order.payExpireTime(), now);
        } else if (order.status() == OrderStatus.PAID) {
            if (isDuplicateTicket) {
                userRateLimitPort.rebindQueuedHold(key, resv.ticketId(), order.ticketId());
            }
            Instant end = campaignRepository.findById(order.campaignId()).map(Campaign::endTime).orElse(now);
            userRateLimitPort.markPaid(key, order.ticketId(), order.orderId(), order.paymentId(), end, now);
        } else if (order.status() == OrderStatus.CANCELED) {
            userRateLimitPort.releaseQueuedHold(key, resv.ticketId());
            userRateLimitPort.deleteBusinessKey(key, order.ticketId());
        }

        if (isDuplicateTicket) {
            // Extra reservation unit held by a duplicate ticket did not consume DB stock -> roll back stock +1.
            quotaReservationPort.rollbackReservation(resv.campaignId(), resv.skuId(), resv.ticketId());
        } else {
            quotaReservationPort.removeReservation(resv.campaignId(), resv.skuId(), resv.ticketId());
        }
    }

    private void applyPersistedFailure(
            QuotaReservationPort.StaleReservation resv,
            BusinessKey key,
            AuditEvent persisted,
            boolean firstFailure) {
        quotaReservationPort.rollbackReservation(resv.campaignId(), resv.skuId(), resv.ticketId());
        userRateLimitPort.releaseQueuedHold(key, resv.ticketId());
        if (SubmitPurchaseUseCase.SUBMIT_ABORT_SOURCE.equals(persisted.source())) {
            ticketCachePort.delete(resv.ticketId());
            return;
        }
        // T093 / T040 / data-model.md §2.3: both createdAt and finalizedAt equal persisted AuditEvent.occurredAt.
        BusinessErrorCode code = parseErrorCode(persisted.detail());
        Instant occurredAt = persisted.occurredAt();
        ticketCachePort.putTerminal(PurchaseTicketView.failed(
                Long.toString(resv.ticketId()),
                resv.userId(),
                resv.campaignId(),
                resv.skuId(),
                code,
                code.defaultMessage(),
                occurredAt,
                occurredAt
        ), TERMINAL_TICKET_TTL);
        if (firstFailure) {
            metricsPort.recordPurchaseFinalized(false);
        }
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
}
