package com.xfwang1993.seckill.application.purchase;

import com.xfwang1993.seckill.application.port.TicketCachePort;
import com.xfwang1993.seckill.domain.audit.AuditEvent;
import com.xfwang1993.seckill.domain.audit.AuditEventRepository;
import com.xfwang1993.seckill.domain.audit.AuditEventType;
import com.xfwang1993.seckill.domain.order.OrderStatus;
import com.xfwang1993.seckill.domain.order.SeckillOrder;
import com.xfwang1993.seckill.domain.order.SeckillOrderRepository;
import com.xfwang1993.seckill.domain.purchase.PurchaseTicketView;
import com.xfwang1993.seckill.domain.purchase.SignedTicketCodec;
import com.xfwang1993.seckill.domain.purchase.TicketStatus;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.Semaphore;

/**
 * Purchase ticket result query use case (US6, FR-7, AC-23, F2, F7, T106).
 *
 * <p>Routes strictly by format: {@code F1.*} verifies HMAC locally with 0 DB/Redis I/O;
 * pure 64-bit positive numeric TSID queries Redis with &gt;3s {@code QUEUED} DB read-through healing
 * and permanent MySQL {@code seckill_order(ticket_id)} / {@code seckill_audit_event(POST_QUEUE_FAILED)} fallback.
 * When Redis is unavailable, DB fallback is bounded by a local Bulkhead returning {@code SYSTEM_BUSY} when saturated.
 */
public final class QueryPurchaseResultUseCase {

    private static final Duration QUEUED_HEAL_THRESHOLD = Duration.ofSeconds(3);
    private static final Duration HEALED_TERMINAL_TTL = Duration.ofMinutes(10);
    private static final int DEFAULT_REDIS_FALLBACK_PERMITS = 64;

    private final SignedTicketCodec signedTicketCodec;
    private final TicketCachePort ticketCachePort;
    private final SeckillOrderRepository orderRepository;
    private final AuditEventRepository auditEventRepository;
    private final Clock clock;
    private volatile Semaphore redisFallbackBulkhead = new Semaphore(DEFAULT_REDIS_FALLBACK_PERMITS);

    public QueryPurchaseResultUseCase(
            SignedTicketCodec signedTicketCodec,
            TicketCachePort ticketCachePort,
            SeckillOrderRepository orderRepository,
            AuditEventRepository auditEventRepository,
            Clock clock) {
        this.signedTicketCodec = Objects.requireNonNull(signedTicketCodec);
        this.ticketCachePort = Objects.requireNonNull(ticketCachePort);
        this.orderRepository = Objects.requireNonNull(orderRepository);
        this.auditEventRepository = Objects.requireNonNull(auditEventRepository);
        this.clock = Objects.requireNonNull(clock);
    }

    public void setRedisFallbackMaxConcurrent(int maxConcurrent) {
        this.redisFallbackBulkhead = new Semaphore(Math.max(1, maxConcurrent));
    }

    private record CacheLookup(Optional<PurchaseTicketView> ticket, boolean redisFailed) {
    }

    public PurchaseTicketView execute(String requestUserId, String ticketId) {
        if (requestUserId == null || requestUserId.isBlank()) {
            throw new DomainException(BusinessErrorCode.UNAUTHENTICATED);
        }
        if (ticketId == null || ticketId.isBlank()) {
            throw new DomainException(BusinessErrorCode.TICKET_NOT_FOUND);
        }

        // Branch 1: Stateless HMAC-SHA256 failed ticket (F1.<payload>.<hmac>) -> pure local verification.
        if (signedTicketCodec.isStatelessFailedTicket(ticketId)) {
            PurchaseTicketView decoded = signedTicketCodec.verifyAndDecodeFailedTicket(ticketId, requestUserId)
                    .orElseThrow(() -> new DomainException(BusinessErrorCode.TICKET_NOT_FOUND));
            ensureOwner(decoded.userId(), requestUserId);
            return decoded;
        }

        // Branch 2: Pure 64-bit positive numeric winning TSID (F2).
        OptionalLong winningIdOpt = signedTicketCodec.parseWinningTicketId(ticketId);
        if (winningIdOpt.isEmpty()) {
            throw new DomainException(BusinessErrorCode.TICKET_NOT_FOUND);
        }
        long winningTicketId = winningIdOpt.getAsLong();

        CacheLookup lookup = safeFindRedisTicket(winningTicketId);
        if (lookup.ticket().isPresent()) {
            PurchaseTicketView cached = lookup.ticket().get();
            ensureOwner(cached.userId(), requestUserId);
            if (cached.status() == TicketStatus.QUEUED) {
                Instant now = clock.instant();
                if (!Duration.between(cached.createdAt(), now).minus(QUEUED_HEAL_THRESHOLD).isNegative()) {
                    // >3s QUEUED self-healing DB read-through.
                    Optional<PurchaseTicketView> persisted = findPersistedTicket(winningTicketId, requestUserId);
                    if (persisted.isPresent()) {
                        safeHealRedis(persisted.get());
                        return persisted.get();
                    }
                }
                return cached;
            }
            if (cached.status() == TicketStatus.SUCCEEDED) {
                // T130: Terminal PAID (with paymentId) or CANCELED cached tickets never change; serve directly without MySQL penetration.
                if ((cached.orderStatus() == OrderStatus.PAID && cached.paymentId() != null)
                        || cached.orderStatus() == OrderStatus.CANCELED) {
                    return cached;
                }
                // Live-enrich PENDING_PAYMENT or paymentId-pending tickets, healing Redis once terminal/updated.
                try {
                    Optional<SeckillOrder> liveOpt = orderRepository.findById(cached.orderId());
                    if (liveOpt.isPresent()) {
                        PurchaseTicketView live = fromOrder(winningTicketId, liveOpt.get());
                        if (live.orderStatus() != cached.orderStatus()
                                || !Objects.equals(live.paymentId(), cached.paymentId())) {
                            safeHealRedis(live);
                        }
                        return live;
                    }
                    return cached;
                } catch (RuntimeException ex) {
                    return cached;
                }
            }
            return cached;
        }

        if (lookup.redisFailed()) {
            // T106 / plan.md §关键依赖容错第 4 项: bound concurrent DB fallbacks when Redis is down.
            Semaphore bulkhead = this.redisFallbackBulkhead;
            if (!bulkhead.tryAcquire()) {
                throw new DomainException(BusinessErrorCode.SYSTEM_BUSY);
            }
            try {
                return findPersistedTicket(winningTicketId, requestUserId)
                        .orElseThrow(() -> new DomainException(BusinessErrorCode.TICKET_NOT_FOUND));
            } finally {
                bulkhead.release();
            }
        }

        return findPersistedTicket(winningTicketId, requestUserId)
                .orElseThrow(() -> new DomainException(BusinessErrorCode.TICKET_NOT_FOUND));
    }

    private Optional<PurchaseTicketView> findPersistedTicket(long winningTicketId, String requestUserId) {
        String ticketId = Long.toString(winningTicketId);
        // Branch 3: Redis miss / expired -> permanent MySQL seckill_order fallback (C-17).
        Optional<SeckillOrder> orderOpt = orderRepository.findByTicketId(winningTicketId);
        if (orderOpt.isPresent()) {
            SeckillOrder order = orderOpt.get();
            ensureOwner(order.userId(), requestUserId);
            return Optional.of(fromOrder(order));
        }

        Optional<AuditEvent> linked = auditEventRepository.findByBizRefAndType(ticketId, AuditEventType.DUPLICATE_TICKET);
        if (linked.isPresent()) {
            ensureOwner(linked.get().userId(), requestUserId);
            Optional<SeckillOrder> original = orderRepository.findById(linked.get().orderId());
            if (original.isPresent()) {
                return Optional.of(fromOrder(winningTicketId, original.get()));
            }
        }

        // Branch 4: Rare post-queue boundary failure fallback via seckill_audit_event(POST_QUEUE_FAILED).
        Optional<AuditEvent> auditOpt = auditEventRepository.findByBizRefAndType(ticketId, AuditEventType.POST_QUEUE_FAILED);
        if (auditOpt.isPresent()) {
            AuditEvent event = auditOpt.get();
            // T092: Aborted pre-acceptance submissions never returned a ticket to the client (FR-5.8).
            if (SubmitPurchaseUseCase.SUBMIT_ABORT_SOURCE.equals(event.source())) {
                return Optional.empty();
            }
            ensureOwner(event.userId(), requestUserId);
            BusinessErrorCode code = parseErrorCode(event.detail());
            return Optional.of(PurchaseTicketView.failed(
                    ticketId,
                    event.userId(),
                    event.campaignId(),
                    event.skuId(),
                    code,
                    code.defaultMessage(),
                    event.occurredAt(),
                    event.occurredAt()
            ));
        }

        return Optional.empty();
    }

    private PurchaseTicketView fromOrder(SeckillOrder order) {
        return fromOrder(order.ticketId(), order);
    }

    private PurchaseTicketView fromOrder(long ticketId, SeckillOrder order) {
        // F7: createdAt = order.createdAt; finalizedAt = paymentCreatedAt ?? createdAt.
        Instant finalizedAt = order.paymentCreatedAt() != null ? order.paymentCreatedAt() : order.createdAt();
        return PurchaseTicketView.succeeded(
                ticketId,
                order.userId(),
                order.campaignId(),
                order.skuId(),
                order.orderId(),
                order.paymentId(),
                order.status(),
                order.createdAt(),
                finalizedAt
        );
    }

    private void ensureOwner(String ownerUserId, String requestUserId) {
        if (!Objects.equals(ownerUserId, requestUserId)) {
            throw new DomainException(BusinessErrorCode.FORBIDDEN, "无权查看他人抢购凭证");
        }
    }

    private CacheLookup safeFindRedisTicket(long ticketId) {
        try {
            return new CacheLookup(ticketCachePort.find(ticketId), false);
        } catch (RuntimeException ex) {
            // Redis unavailable: mark failure so DB fallback runs through the concurrency bulkhead (T106).
            return new CacheLookup(Optional.empty(), true);
        }
    }

    private void safeHealRedis(PurchaseTicketView view) {
        try {
            ticketCachePort.putTerminal(view, HEALED_TERMINAL_TTL);
        } catch (RuntimeException ignored) {
            // Best-effort heal.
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
