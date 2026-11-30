package com.xfwang1993.seckill.application.purchase;

import com.xfwang1993.seckill.application.port.CampaignCachePort;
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
import com.xfwang1993.seckill.domain.campaign.StockIndicator;
import com.xfwang1993.seckill.domain.order.OrderStatus;
import com.xfwang1993.seckill.domain.order.SeckillOrder;
import com.xfwang1993.seckill.domain.order.SeckillOrderRepository;
import com.xfwang1993.seckill.domain.purchase.PurchaseTicketView;
import com.xfwang1993.seckill.domain.purchase.SignedTicketCodec;
import com.xfwang1993.seckill.domain.purchase.TicketStatus;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.BusinessKey;
import com.xfwang1993.seckill.domain.shared.DomainException;
import com.xfwang1993.seckill.domain.shared.IdGenerator;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * High-concurrency purchase submission use case (US5, US7, BR-21, BR-13, F1, AC-1, AC-2, AC-3, T091-T095, T125).
 *
 * <p>Enforces 5/s per-user rate limiting ahead of uncached DB lookups (BR-21 / T125), uses a two-phase
 * {@code INFLIGHT -> QUEUED} business-key hold so concurrent duplicates never receive an uncommitted ticket (T091),
 * fences ambiguous broker acks via a DB SKU-row lock before rollback (T092), and restores active business keys
 * alongside stock during Redis cold recovery (T094).
 */
public final class SubmitPurchaseUseCase {

    public static final String SUBMIT_ABORT_SOURCE = "SUBMIT_ABORT";

    private static final Duration QUEUED_TICKET_TTL = Duration.ofSeconds(300);
    private static final Duration WARMUP_POST_END_BUFFER = Duration.ofHours(24);
    private static final int INFLIGHT_WAIT_ATTEMPTS = 25;
    private static final long INFLIGHT_WAIT_SLEEP_MS = 10L;

    private final CampaignRepository campaignRepository;
    private final SeckillOrderRepository orderRepository;
    private final AuditEventRepository auditEventRepository;
    private final CampaignCachePort campaignCachePort;
    private final UserRateLimitPort userRateLimitPort;
    private final QuotaReservationPort quotaReservationPort;
    private final TicketCachePort ticketCachePort;
    private final PurchaseQueuePort purchaseQueuePort;
    private final TransactionTemplatePort transactionTemplate;
    private final PurchaseMetricsPort metricsPort;
    private final SignedTicketCodec signedTicketCodec;
    private final IdGenerator idGenerator;
    private final Clock clock;

    public SubmitPurchaseUseCase(
            CampaignRepository campaignRepository,
            SeckillOrderRepository orderRepository,
            AuditEventRepository auditEventRepository,
            CampaignCachePort campaignCachePort,
            UserRateLimitPort userRateLimitPort,
            QuotaReservationPort quotaReservationPort,
            TicketCachePort ticketCachePort,
            PurchaseQueuePort purchaseQueuePort,
            TransactionTemplatePort transactionTemplate,
            PurchaseMetricsPort metricsPort,
            SignedTicketCodec signedTicketCodec,
            IdGenerator idGenerator,
            Clock clock) {
        this.campaignRepository = Objects.requireNonNull(campaignRepository);
        this.orderRepository = Objects.requireNonNull(orderRepository);
        this.auditEventRepository = Objects.requireNonNull(auditEventRepository);
        this.campaignCachePort = Objects.requireNonNull(campaignCachePort);
        this.userRateLimitPort = Objects.requireNonNull(userRateLimitPort);
        this.quotaReservationPort = Objects.requireNonNull(quotaReservationPort);
        this.ticketCachePort = Objects.requireNonNull(ticketCachePort);
        this.purchaseQueuePort = Objects.requireNonNull(purchaseQueuePort);
        this.transactionTemplate = Objects.requireNonNull(transactionTemplate);
        this.metricsPort = Objects.requireNonNull(metricsPort);
        this.signedTicketCodec = Objects.requireNonNull(signedTicketCodec);
        this.idGenerator = Objects.requireNonNull(idGenerator);
        this.clock = Objects.requireNonNull(clock);
    }

    public record Command(String userId, long campaignId, String skuId, String traceId) {
    }

    public record Result(
            String ticketId,
            TicketStatus status,
            boolean duplicate,
            BusinessErrorCode code,
            String message,
            Long orderId,
            String paymentId,
            OrderStatus orderStatus
    ) {
        public static Result accepted(String ticketId) {
            return new Result(ticketId, TicketStatus.QUEUED, false, null, null, null, null, null);
        }

        public static Result duplicateQueued(String ticketId) {
            return new Result(
                    ticketId, TicketStatus.QUEUED, true,
                    BusinessErrorCode.DUPLICATE_REQUEST, "您已提交过抢购，正在排队，请稍候",
                    null, null, null
            );
        }

        public static Result duplicateOrder(String ticketId, SeckillOrder order) {
            return new Result(
                    ticketId, TicketStatus.SUCCEEDED, true,
                    BusinessErrorCode.DUPLICATE_REQUEST, duplicateMessageFor(order.status()),
                    order.orderId(), order.paymentId(), order.status()
            );
        }

        public static Result duplicateFromBk(String ticketId, Long orderId, String paymentId, OrderStatus orderStatus) {
            return new Result(
                    ticketId,
                    orderId != null ? TicketStatus.SUCCEEDED : TicketStatus.QUEUED,
                    true,
                    BusinessErrorCode.DUPLICATE_REQUEST,
                    duplicateMessageFor(orderStatus),
                    orderId,
                    paymentId,
                    orderStatus
            );
        }

        private static String duplicateMessageFor(OrderStatus status) {
            if (status == OrderStatus.PENDING_PAYMENT) {
                return "您已提交过抢购，已为您保留商品，请尽快支付";
            }
            if (status == OrderStatus.PAID) {
                return "您已成功购买该商品，请勿重复提交";
            }
            return "您已提交过抢购，正在排队，请稍候";
        }
    }

    private record PreCheck(boolean canAttemptReserve, Campaign campaign, CampaignSku sku, BusinessErrorCode failCode, String failMessage) {
    }

    private enum AbortFenceOutcome {
        ORDER_ALREADY_COMMITTED,
        ABORTED_DURABLY,
        FENCE_UNAVAILABLE
    }

    public Result execute(Command command) {
        long startNanos = System.nanoTime();
        String metricResult = "error";
        try {
            if (command == null || command.userId() == null || command.userId().isBlank()) {
                metricResult = "rejected";
                metricsPort.recordPurchaseRequest("rejected", BusinessErrorCode.UNAUTHENTICATED.name());
                throw new DomainException(BusinessErrorCode.UNAUTHENTICATED);
            }
            if (command.campaignId() <= 0 || command.skuId() == null || command.skuId().isBlank() || command.skuId().length() > 64) {
                metricResult = "rejected";
                metricsPort.recordPurchaseRequest("rejected", BusinessErrorCode.INVALID_PARAMETER.name());
                throw DomainException.invalidParameter("skuId", "活动 ID 与 SKU ID 必须合法");
            }

            String trimmedSkuId = command.skuId().trim();
            Instant now = clock.instant();
            BusinessKey businessKey = new BusinessKey(command.userId(), command.campaignId(), trimmedSkuId);

            // Step 1 (T125 / BR-21): Only pre-evaluate holdFlag from pure in-memory L1 cache before rate limiting.
            // Uncached/nonexistent/unlocked campaigns run Lua-1 (rate limit + dedup) BEFORE any MySQL query.
            Optional<Campaign> cachedCampaign = campaignCachePort.getCachedCampaignMetadata(command.campaignId(), now);
            PreCheck preCheck = cachedCampaign.isPresent()
                    ? evaluatePreCheckFromCampaign(cachedCampaign.get(), trimmedSkuId, now)
                    : null;
            boolean requestHoldInLua1 = preCheck != null && preCheck.canAttemptReserve();
            long candidateTicketId = requestHoldInLua1 ? idGenerator.nextId() : 0L;

            // Step 2: Atomic Lua-1 (5/s sliding window + seckill:bk dedup; writes INFLIGHT hold ONLY if holdFlag == true).
            UserRateLimitPort.CheckResult check;
            try {
                check = userRateLimitPort.checkRateLimitAndDedup(businessKey, candidateTicketId, requestHoldInLua1, now);
            } catch (RuntimeException ex) {
                metricsPort.recordLocalFaultRejection(command.campaignId(), trimmedSkuId, clock.instant());
                metricsPort.recordPurchaseRequest("error", BusinessErrorCode.SYSTEM_BUSY.name());
                throw new DomainException(BusinessErrorCode.SYSTEM_BUSY, BusinessErrorCode.SYSTEM_BUSY.defaultMessage(), ex);
            }

            if (check.outcome() == UserRateLimitPort.Outcome.RATE_LIMITED) {
                metricResult = "rejected";
                metricsPort.recordPurchaseRequest("rejected", BusinessErrorCode.TOO_MANY_REQUESTS.name());
                throw new DomainException(BusinessErrorCode.TOO_MANY_REQUESTS);
            }

            // Handle duplicate or concurrent INFLIGHT hold (T091, T094, T095).
            boolean holdAcquired = (check.outcome() == UserRateLimitPort.Outcome.ACQUIRED);
            if (check.outcome() == UserRateLimitPort.Outcome.DUPLICATE) {
                Optional<Result> resolved = resolveDuplicateOrStale(businessKey, check.existingBusinessKeyValue(), now);
                if (resolved.isPresent()) {
                    metricResult = "duplicate";
                    metricsPort.recordPurchaseRequest("duplicate", BusinessErrorCode.DUPLICATE_REQUEST.name());
                    return resolved.get();
                }
                // Provisional INFLIGHT was released (first request failed) or stale CANCELED bk evicted:
                // re-evaluate freshly without consuming another rate-limit slot.
                preCheck = evaluatePreCheck(command.campaignId(), trimmedSkuId, clock.instant());
                if (preCheck.canAttemptReserve()) {
                    candidateTicketId = idGenerator.nextId();
                    UserRateLimitPort.CheckResult reacquire = acquireHoldWithRetry(businessKey, candidateTicketId, clock.instant());
                    if (reacquire.outcome() == UserRateLimitPort.Outcome.DUPLICATE) {
                        Optional<Result> secondResolved = resolveDuplicateOrStale(businessKey, reacquire.existingBusinessKeyValue(), clock.instant());
                        if (secondResolved.isPresent()) {
                            metricResult = "duplicate";
                            metricsPort.recordPurchaseRequest("duplicate", BusinessErrorCode.DUPLICATE_REQUEST.name());
                            return secondResolved.get();
                        }
                        metricsPort.recordPurchaseRequest("error", BusinessErrorCode.SYSTEM_BUSY.name());
                        throw new DomainException(BusinessErrorCode.SYSTEM_BUSY);
                    }
                    holdAcquired = true;
                }
            } else if (!holdAcquired) {
                // Cold cache miss path (T125): rate limit & dedup passed; now load campaign metadata from DB.
                if (preCheck == null) {
                    preCheck = evaluatePreCheck(command.campaignId(), trimmedSkuId, now);
                }
                if (preCheck.canAttemptReserve()) {
                    candidateTicketId = idGenerator.nextId();
                    UserRateLimitPort.CheckResult holdResult = acquireHoldWithRetry(businessKey, candidateTicketId, now);
                    if (holdResult.outcome() == UserRateLimitPort.Outcome.DUPLICATE) {
                        Optional<Result> resolved = resolveDuplicateOrStale(businessKey, holdResult.existingBusinessKeyValue(), clock.instant());
                        if (resolved.isPresent()) {
                            metricResult = "duplicate";
                            metricsPort.recordPurchaseRequest("duplicate", BusinessErrorCode.DUPLICATE_REQUEST.name());
                            return resolved.get();
                        }
                        // Retry acquisition once after evicting stale canceled bk.
                        holdResult = acquireHoldWithRetry(businessKey, candidateTicketId, clock.instant());
                        if (holdResult.outcome() != UserRateLimitPort.Outcome.ACQUIRED) {
                            metricsPort.recordPurchaseRequest("error", BusinessErrorCode.SYSTEM_BUSY.name());
                            throw new DomainException(BusinessErrorCode.SYSTEM_BUSY);
                        }
                    }
                    holdAcquired = true;
                }
            }

            // Step 3 (F1): Fast-fail path (PASSED_NO_HOLD) -> zero DB/Redis/MQ writes (except cold active-order fallback).
            if (!holdAcquired || preCheck == null || !preCheck.canAttemptReserve()) {
                PreCheck effectivePreCheck = preCheck != null ? preCheck : evaluatePreCheck(command.campaignId(), trimmedSkuId, now);
                Optional<Result> coldDuplicate = checkColdActiveOrderFallback(businessKey, effectivePreCheck, now);
                if (coldDuplicate.isPresent()) {
                    metricResult = "duplicate";
                    metricsPort.recordPurchaseRequest("duplicate", BusinessErrorCode.DUPLICATE_REQUEST.name());
                    return coldDuplicate.get();
                }
                String failedTicket = signedTicketCodec.signFailedTicket(
                        businessKey.userId(),
                        businessKey.campaignId(),
                        businessKey.skuId(),
                        effectivePreCheck.failCode(),
                        effectivePreCheck.failMessage(),
                        now
                );
                metricResult = "accepted";
                metricsPort.recordPurchaseRequest("accepted", effectivePreCheck.failCode().name());
                metricsPort.recordPurchaseFinalized(false);
                return Result.accepted(failedTicket);
            }

            // Step 4: Winning attempt path (INFLIGHT:{candidateTicketId} acquired).
            // T130: invoke stock_reserve.lua directly without extra pre-GET RTT; only rebuild on -1 (missing stock key).
            QuotaReservationPort.ReserveResult reserve;
            try {
                reserve = quotaReservationPort.reserveStock(
                        businessKey.campaignId(), businessKey.skuId(), candidateTicketId, businessKey.userId(), now);
                if (!reserve.reserved() && reserve.remainingAfter() == -1) {
                    // Cold Redis miss (T094): rebuild active bk keys BEFORE warming stock - inFlight.
                    rebuildCampaignSkuRedisState(preCheck.campaign(), preCheck.sku(), now);
                    // Re-check if cold rebuild revealed an active order for this buyer.
                    Optional<SeckillOrder> activeAfterRebuild = findVerifiedActiveOrder(businessKey);
                    if (activeAfterRebuild.isPresent()) {
                        safeReleaseQueuedHold(businessKey, candidateTicketId);
                        SeckillOrder active = activeAfterRebuild.get();
                        syncActiveOrderBkBestEffort(businessKey, active, preCheck.campaign(), now);
                        metricResult = "duplicate";
                        metricsPort.recordPurchaseRequest("duplicate", BusinessErrorCode.DUPLICATE_REQUEST.name());
                        return Result.duplicateOrder(Long.toString(active.ticketId()), active);
                    }
                    reserve = quotaReservationPort.reserveStock(
                            businessKey.campaignId(), businessKey.skuId(), candidateTicketId, businessKey.userId(), now);
                }
            } catch (RuntimeException ex) {
                safeReleaseQueuedHold(businessKey, candidateTicketId);
                metricsPort.recordLocalFaultRejection(command.campaignId(), trimmedSkuId, clock.instant());
                metricsPort.recordPurchaseRequest("error", BusinessErrorCode.SYSTEM_BUSY.name());
                throw new DomainException(BusinessErrorCode.SYSTEM_BUSY, BusinessErrorCode.SYSTEM_BUSY.defaultMessage(), ex);
            }

            if (!reserve.reserved()) {
                // Concurrent sell-out: release provisional INFLIGHT hold immediately.
                safeReleaseQueuedHold(businessKey, candidateTicketId);
                campaignCachePort.evictStockIndicator(businessKey.campaignId(), businessKey.skuId());
                // T094: verify if buyer already holds an active order whose bk expired.
                Optional<Result> activeDuplicate = checkActiveBuyerOnSellOut(businessKey, preCheck.campaign(), now);
                if (activeDuplicate.isPresent()) {
                    metricResult = "duplicate";
                    metricsPort.recordPurchaseRequest("duplicate", BusinessErrorCode.DUPLICATE_REQUEST.name());
                    return activeDuplicate.get();
                }
                String failedTicket = signedTicketCodec.signFailedTicket(
                        businessKey.userId(),
                        businessKey.campaignId(),
                        businessKey.skuId(),
                        BusinessErrorCode.OUT_OF_STOCK,
                        BusinessErrorCode.OUT_OF_STOCK.defaultMessage(),
                        now
                );
                metricResult = "accepted";
                metricsPort.recordPurchaseRequest("accepted", BusinessErrorCode.OUT_OF_STOCK.name());
                metricsPort.recordPurchaseFinalized(false);
                return Result.accepted(failedTicket);
            }

            if (reserve.remainingAfter() == 0) {
                campaignCachePort.evictStockIndicator(businessKey.campaignId(), businessKey.skuId());
            }

            // Step 5: Write Redis winning ticket QUEUED + synchronous broker-confirmed MQ publish.
            PurchaseTicketView queuedTicket = PurchaseTicketView.queued(
                    candidateTicketId, businessKey.userId(), businessKey.campaignId(), businessKey.skuId(), now);
            try {
                ticketCachePort.putQueued(queuedTicket, QUEUED_TICKET_TTL);
                purchaseQueuePort.publishOrderCreateSync(new PurchaseQueuePort.OrderCreateMessage(
                        candidateTicketId,
                        businessKey.userId(),
                        businessKey.campaignId(),
                        businessKey.skuId(),
                        now,
                        command.traceId()
                ));
            } catch (RuntimeException ex) {
                boolean definiteNotSent = (ex instanceof PurchaseQueuePort.PublishException pe && !pe.isAmbiguous());
                if (definiteNotSent) {
                    safeRollbackAfterQueueFailure(businessKey, candidateTicketId);
                    metricsPort.recordLocalFaultRejection(command.campaignId(), trimmedSkuId, clock.instant());
                    metricsPort.recordPurchaseRequest("error", BusinessErrorCode.SYSTEM_BUSY.name());
                    throw new DomainException(BusinessErrorCode.SYSTEM_BUSY, BusinessErrorCode.SYSTEM_BUSY.defaultMessage(), ex);
                }
                // T092: Ambiguous MQ acknowledgment -> establish durable DB fence serialized with consumer Tx 1.
                AbortFenceOutcome fence = fenceAmbiguousSubmission(businessKey, candidateTicketId);
                if (fence == AbortFenceOutcome.ORDER_ALREADY_COMMITTED) {
                    safeCommitQueuedHold(businessKey, candidateTicketId);
                    metricResult = "accepted";
                    metricsPort.recordPurchaseRequest("accepted", "OK");
                    return Result.accepted(Long.toString(candidateTicketId));
                }
                if (fence == AbortFenceOutcome.ABORTED_DURABLY) {
                    safeRollbackAfterQueueFailure(businessKey, candidateTicketId);
                } else {
                    // Both MQ and DB unreachable: release INFLIGHT hold & ticket so caller gets SYSTEM_BUSY;
                    // leave seckill:resv intact for ReservationRecoveryJob to reconcile once DB recovers.
                    safeReleaseQueuedHold(businessKey, candidateTicketId);
                    try {
                        ticketCachePort.delete(candidateTicketId);
                    } catch (RuntimeException ignored) {
                        // Best-effort cleanup.
                    }
                }
                metricsPort.recordLocalFaultRejection(command.campaignId(), trimmedSkuId, clock.instant());
                metricsPort.recordPurchaseRequest("error", BusinessErrorCode.SYSTEM_BUSY.name());
                throw new DomainException(BusinessErrorCode.SYSTEM_BUSY, BusinessErrorCode.SYSTEM_BUSY.defaultMessage(), ex);
            }

            // T091: Promote INFLIGHT:{candidateTicketId} -> QUEUED:{candidateTicketId} only after MQ confirmed.
            safeCommitQueuedHold(businessKey, candidateTicketId);
            metricResult = "accepted";
            metricsPort.recordPurchaseRequest("accepted", "OK");
            return Result.accepted(Long.toString(candidateTicketId));
        } catch (DomainException ex) {
            throw ex;
        } catch (RuntimeException ex) {
            metricsPort.recordLocalFaultRejection(command.campaignId(), command.skuId().trim(), clock.instant());
            metricsPort.recordPurchaseRequest("error", BusinessErrorCode.SYSTEM_BUSY.name());
            throw new DomainException(BusinessErrorCode.SYSTEM_BUSY, BusinessErrorCode.SYSTEM_BUSY.defaultMessage(), ex);
        } finally {
            Duration elapsed = Duration.ofNanos(System.nanoTime() - startNanos);
            metricsPort.recordPurchaseDuration(metricResult, elapsed);
        }
    }

    private PreCheck evaluatePreCheck(long campaignId, String skuId, Instant now) {
        Optional<Campaign> campaignOpt = campaignCachePort.getCampaignMetadata(
                campaignId, now, () -> campaignRepository.findById(campaignId));
        if (campaignOpt.isEmpty()) {
            return new PreCheck(false, null, null, BusinessErrorCode.ACTIVITY_NOT_FOUND, BusinessErrorCode.ACTIVITY_NOT_FOUND.defaultMessage());
        }
        return evaluatePreCheckFromCampaign(campaignOpt.get(), skuId, now);
    }

    private PreCheck evaluatePreCheckFromCampaign(Campaign campaign, String skuId, Instant now) {
        CampaignStatus status = campaign.statusAt(now);
        if (status == CampaignStatus.CANCELED) {
            return new PreCheck(false, campaign, null, BusinessErrorCode.ACTIVITY_CANCELED, BusinessErrorCode.ACTIVITY_CANCELED.defaultMessage());
        }
        if (status == CampaignStatus.NOT_STARTED) {
            String msg = "活动还没开始，" + campaign.startTime() + " 准时开抢";
            return new PreCheck(false, campaign, null, BusinessErrorCode.ACTIVITY_NOT_STARTED, msg);
        }
        if (status == CampaignStatus.ENDED) {
            return new PreCheck(false, campaign, null, BusinessErrorCode.ACTIVITY_ENDED, BusinessErrorCode.ACTIVITY_ENDED.defaultMessage());
        }
        Optional<CampaignSku> skuOpt = campaign.findSku(skuId);
        if (skuOpt.isEmpty()) {
            return new PreCheck(false, campaign, null, BusinessErrorCode.SKU_NOT_IN_ACTIVITY, BusinessErrorCode.SKU_NOT_IN_ACTIVITY.defaultMessage());
        }
        CampaignSku sku = skuOpt.get();
        long campaignId = campaign.campaignId();
        StockIndicator indicator = campaignCachePort.getStockIndicator(
                campaignId,
                skuId,
                () -> {
                    OptionalInt redisStock = quotaReservationPort.getCurrentStock(campaignId, skuId);
                    if (redisStock.isPresent()) {
                        return StockIndicator.fromRemainingStock(redisStock.getAsInt());
                    }
                    // Cold Redis during IN_PROGRESS: rebuild stock & active bk keys before declaring SOLD_OUT.
                    rebuildCampaignSkuRedisState(campaign, sku, now);
                    return quotaReservationPort.getCurrentStock(campaignId, skuId)
                            .stream()
                            .mapToObj(StockIndicator::fromRemainingStock)
                            .findFirst()
                            .orElseGet(() -> campaignRepository.findSku(campaignId, skuId)
                                    .map(CampaignSku::stockIndicator)
                                    .orElseGet(sku::stockIndicator));
                }
        );
        if (indicator == StockIndicator.SOLD_OUT) {
            return new PreCheck(false, campaign, sku, BusinessErrorCode.OUT_OF_STOCK, BusinessErrorCode.OUT_OF_STOCK.defaultMessage());
        }
        return new PreCheck(true, campaign, sku, null, null);
    }

    /**
     * T094: Rebuilds active {@code seckill:bk} keys from MySQL BEFORE warming {@code seckill:stock}
     * (subtracting any in-flight {@code seckill:resv}) so traffic never opens with missing active dedup keys.
     */
    private void rebuildCampaignSkuRedisState(Campaign campaign, CampaignSku sku, Instant now) {
        long campaignId = campaign.campaignId();
        String skuId = sku.skuId();
        List<SeckillOrder> activeOrders = orderRepository.findActiveByCampaignAndSku(campaignId, skuId);
        for (SeckillOrder active : activeOrders) {
            BusinessKey activeKey = new BusinessKey(active.userId(), campaignId, skuId);
            syncActiveOrderBkBestEffort(activeKey, active, campaign, now);
        }
        CampaignSku freshSku = campaignRepository.findSku(campaignId, skuId).orElse(sku);
        int inFlight = Math.max(0, quotaReservationPort.countInFlightReservations(campaignId, skuId));
        int targetStock = Math.max(0, freshSku.remainingStock() - inFlight);
        Duration ttl = Duration.between(now, campaign.endTime().plus(WARMUP_POST_END_BUFFER));
        if (ttl.isNegative() || ttl.isZero()) {
            ttl = WARMUP_POST_END_BUFFER;
        }
        quotaReservationPort.warmupStock(campaignId, skuId, targetStock, ttl);
        campaignCachePort.evictActiveBuyerIds(campaignId, skuId);
    }

    private Optional<Result> checkColdActiveOrderFallback(BusinessKey businessKey, PreCheck preCheck, Instant now) {
        if (preCheck.failCode() == BusinessErrorCode.ACTIVITY_ENDED
                || preCheck.failCode() == BusinessErrorCode.ACTIVITY_CANCELED) {
            Optional<SeckillOrder> activeOrder = findVerifiedActiveOrder(businessKey);
            if (activeOrder.isPresent()) {
                SeckillOrder order = activeOrder.get();
                if (preCheck.campaign() != null) {
                    syncActiveOrderBkBestEffort(businessKey, order, preCheck.campaign(), now);
                }
                return Optional.of(Result.duplicateOrder(Long.toString(order.ticketId()), order));
            }
            return Optional.empty();
        }
        if (preCheck.failCode() == BusinessErrorCode.OUT_OF_STOCK && preCheck.campaign() != null) {
            return checkActiveBuyerOnSellOut(businessKey, preCheck.campaign(), now);
        }
        return Optional.empty();
    }

    private Optional<Result> checkActiveBuyerOnSellOut(BusinessKey businessKey, Campaign campaign, Instant now) {
        // Bounded L1 active-buyer lookup (<= 100 active buyers/SKU per BR-5) keeps 50k QPS sell-out storms off MySQL.
        Set<String> activeBuyers = campaignCachePort.getActiveBuyerIds(
                businessKey.campaignId(),
                businessKey.skuId(),
                () -> orderRepository.findActiveByCampaignAndSku(businessKey.campaignId(), businessKey.skuId()).stream()
                        .map(SeckillOrder::userId)
                        .collect(Collectors.toSet())
        );
        if (!activeBuyers.contains(businessKey.userId())) {
            return Optional.empty();
        }
        Optional<SeckillOrder> activeOrder = findVerifiedActiveOrder(businessKey);
        if (activeOrder.isEmpty()) {
            campaignCachePort.evictActiveBuyerIds(businessKey.campaignId(), businessKey.skuId());
            return Optional.empty();
        }
        SeckillOrder order = activeOrder.get();
        syncActiveOrderBkBestEffort(businessKey, order, campaign, now);
        return Optional.of(Result.duplicateOrder(Long.toString(order.ticketId()), order));
    }

    private UserRateLimitPort.CheckResult acquireHoldWithRetry(BusinessKey key, long candidateTicketId, Instant now) {
        try {
            return userRateLimitPort.acquireInFlightHold(key, candidateTicketId, now);
        } catch (RuntimeException ex) {
            metricsPort.recordLocalFaultRejection(key.campaignId(), key.skuId(), clock.instant());
            metricsPort.recordPurchaseRequest("error", BusinessErrorCode.SYSTEM_BUSY.name());
            throw new DomainException(BusinessErrorCode.SYSTEM_BUSY, BusinessErrorCode.SYSTEM_BUSY.defaultMessage(), ex);
        }
    }

    /**
     * Resolves Redis {@code DUPLICATE} hit safely:
     * - T091: waits briefly for provisional {@code INFLIGHT:{tid}} to either commit or release (never returns uncommitted ticket).
     * - T094: if {@code PENDING_PAYMENT}/{@code PAID} bk points to an already-CANCELED DB order, evicts stale bk and returns empty.
     * - T095: verifies user/campaign/sku ownership before returning any duplicate ticket/order.
     */
    private Optional<Result> resolveDuplicateOrStale(BusinessKey businessKey, String initialBkValue, Instant now) {
        String bkValue = initialBkValue;
        if (bkValue != null && bkValue.startsWith("INFLIGHT:")) {
            bkValue = awaitInFlightResolution(businessKey, bkValue);
            if (bkValue == null) {
                // First request released its provisional hold (e.g., OUT_OF_STOCK or MQ abort) -> re-evaluate freshly.
                return Optional.empty();
            }
            if (bkValue.startsWith("INFLIGHT:")) {
                // Still unresolved after bounded wait: check if DB order already landed before shedding.
                Optional<SeckillOrder> activeOrder = findVerifiedActiveOrder(businessKey);
                if (activeOrder.isPresent()) {
                    return Optional.of(Result.duplicateOrder(Long.toString(activeOrder.get().ticketId()), activeOrder.get()));
                }
                throw new DomainException(BusinessErrorCode.SYSTEM_BUSY);
            }
        }

        if (bkValue == null || bkValue.isBlank()) {
            return findVerifiedActiveOrder(businessKey)
                    .map(o -> Result.duplicateOrder(Long.toString(o.ticketId()), o));
        }

        String[] parts = bkValue.split(":", 4);
        String state = parts[0];
        String origTicketId = parts.length > 1 ? parts[1] : "";
        Long parsedTicketId = tryParseLong(origTicketId);

        if ("QUEUED".equals(state)) {
            // T095 / T130: Check Redis ticket cache FIRST so hot QUEUED/PAID duplicates avoid MySQL penetration.
            if (parsedTicketId == null || parsedTicketId <= 0) {
                throw new DomainException(BusinessErrorCode.SYSTEM_BUSY);
            }
            Optional<PurchaseTicketView> cachedTicket = safeFindCachedTicket(parsedTicketId);
            if (cachedTicket.isPresent()) {
                PurchaseTicketView view = cachedTicket.get();
                if (!matchesBusinessKey(view, businessKey)) {
                    throw new DomainException(BusinessErrorCode.SYSTEM_BUSY);
                }
                if (view.status() == TicketStatus.QUEUED) {
                    return Optional.of(Result.duplicateQueued(origTicketId));
                }
                if (view.status() == TicketStatus.SUCCEEDED && view.orderStatus() == OrderStatus.PAID) {
                    return Optional.of(Result.duplicateFromBk(origTicketId, view.orderId(), view.paymentId(), OrderStatus.PAID));
                }
            }
            Optional<SeckillOrder> activeOrder = findVerifiedActiveOrder(businessKey);
            if (activeOrder.isPresent()) {
                return Optional.of(Result.duplicateOrder(Long.toString(activeOrder.get().ticketId()), activeOrder.get()));
            }
            return Optional.of(Result.duplicateQueued(origTicketId));
        }

        Long orderId = (parts.length > 2 && !parts[2].isBlank()) ? tryParseLong(parts[2]) : null;
        if ("PAID".equals(state) && parsedTicketId != null && parsedTicketId > 0 && orderId != null) {
            // T130: PAID is terminal (never transitions to CANCELED); serve verified cached PAID duplicate without hitting MySQL.
            Optional<PurchaseTicketView> cachedTicket = safeFindCachedTicket(parsedTicketId);
            if (cachedTicket.isPresent()
                    && matchesBusinessKey(cachedTicket.get(), businessKey)
                    && cachedTicket.get().orderStatus() == OrderStatus.PAID) {
                String paymentId = (parts.length > 3 && !parts[3].isBlank()) ? parts[3] : cachedTicket.get().paymentId();
                return Optional.of(Result.duplicateFromBk(origTicketId, orderId, paymentId, OrderStatus.PAID));
            }
        }

        // PENDING_PAYMENT or uncached PAID in Redis bk: verify authoritative DB state and ownership (T094, T095).
        Optional<SeckillOrder> activeOrder = findVerifiedActiveOrder(businessKey);
        if (activeOrder.isPresent()) {
            return Optional.of(Result.duplicateOrder(Long.toString(activeOrder.get().ticketId()), activeOrder.get()));
        }

        Optional<SeckillOrder> referenced = Optional.empty();
        if (orderId != null) {
            referenced = orderRepository.findById(orderId);
        } else if (parsedTicketId != null) {
            referenced = orderRepository.findByTicketId(parsedTicketId);
        }
        if (referenced.isPresent()) {
            SeckillOrder order = referenced.get();
            if (!matchesBusinessKey(order, businessKey)) {
                throw new DomainException(BusinessErrorCode.SYSTEM_BUSY);
            }
            if (order.status() == OrderStatus.CANCELED) {
                // T094 / BR-8: stale bk left over from a canceled order (e.g. redis_synced=0) -> evict and allow fresh attempt.
                try {
                    userRateLimitPort.deleteBusinessKey(businessKey, order.ticketId());
                } catch (RuntimeException ignored) {
                    // Best-effort cleanup.
                }
                return Optional.empty();
            }
            return Optional.of(Result.duplicateOrder(Long.toString(order.ticketId()), order));
        }

        // No active or referenced DB order found: refuse to return unverified/foreign cached bk.
        if (parsedTicketId != null && parsedTicketId > 0) {
            Optional<PurchaseTicketView> cachedTicket = safeFindCachedTicket(parsedTicketId);
            if (cachedTicket.isPresent() && matchesBusinessKey(cachedTicket.get(), businessKey)) {
                String paymentId = (parts.length > 3 && !parts[3].isBlank()) ? parts[3] : cachedTicket.get().paymentId();
                OrderStatus orderStatus = "PAID".equals(state) ? OrderStatus.PAID : OrderStatus.PENDING_PAYMENT;
                return Optional.of(Result.duplicateFromBk(origTicketId, orderId, paymentId, orderStatus));
            }
        }
        return Optional.empty();
    }

    private String awaitInFlightResolution(BusinessKey businessKey, String initialInFlight) {
        String latest = initialInFlight;
        for (int i = 0; i < INFLIGHT_WAIT_ATTEMPTS; i++) {
            try {
                Thread.sleep(INFLIGHT_WAIT_SLEEP_MS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                return latest;
            }
            try {
                Optional<String> current = userRateLimitPort.findBusinessKeyValue(businessKey);
                if (current.isEmpty()) {
                    return null;
                }
                latest = current.get();
                if (!latest.startsWith("INFLIGHT:")) {
                    return latest;
                }
            } catch (RuntimeException ex) {
                return latest;
            }
        }
        return latest;
    }

    private AbortFenceOutcome fenceAmbiguousSubmission(BusinessKey businessKey, long candidateTicketId) {
        try {
            return transactionTemplate.executeInTransaction(() -> {
                campaignRepository.lockSkuRow(businessKey.campaignId(), businessKey.skuId());
                if (orderRepository.findByTicketId(candidateTicketId).isPresent()) {
                    return AbortFenceOutcome.ORDER_ALREADY_COMMITTED;
                }
                String ref = Long.toString(candidateTicketId);
                if (auditEventRepository.findByBizRefAndType(ref, AuditEventType.DUPLICATE_TICKET).isPresent()) {
                    return AbortFenceOutcome.ORDER_ALREADY_COMMITTED;
                }
                auditEventRepository.saveIgnore(new AuditEvent(
                        idGenerator.nextId(),
                        businessKey.campaignId(),
                        businessKey.skuId(),
                        0L,
                        businessKey.userId(),
                        AuditEventType.POST_QUEUE_FAILED,
                        0,
                        ref,
                        BusinessErrorCode.SYSTEM_BUSY.name(),
                        SUBMIT_ABORT_SOURCE,
                        clock.instant()
                ));
                return AbortFenceOutcome.ABORTED_DURABLY;
            });
        } catch (RuntimeException ex) {
            return AbortFenceOutcome.FENCE_UNAVAILABLE;
        }
    }

    private Optional<SeckillOrder> findVerifiedActiveOrder(BusinessKey key) {
        return orderRepository.findActiveByBusinessKey(key.userId(), key.campaignId(), key.skuId())
                .filter(order -> matchesBusinessKey(order, key));
    }

    private static boolean matchesBusinessKey(SeckillOrder order, BusinessKey key) {
        return Objects.equals(order.userId(), key.userId())
                && order.campaignId() == key.campaignId()
                && Objects.equals(order.skuId(), key.skuId());
    }

    private static boolean matchesBusinessKey(PurchaseTicketView ticket, BusinessKey key) {
        return Objects.equals(ticket.userId(), key.userId())
                && ticket.campaignId() == key.campaignId()
                && Objects.equals(ticket.skuId(), key.skuId());
    }

    private Optional<PurchaseTicketView> safeFindCachedTicket(long ticketId) {
        try {
            return ticketCachePort.find(ticketId);
        } catch (RuntimeException ignored) {
            return Optional.empty();
        }
    }

    private void syncActiveOrderBkBestEffort(BusinessKey key, SeckillOrder order, Campaign campaign, Instant now) {
        try {
            if (order.status() == OrderStatus.PAID) {
                Instant end = campaign != null ? campaign.endTime() : now;
                userRateLimitPort.markPaid(key, order.ticketId(), order.orderId(), order.paymentId(), end, now);
            } else if (order.status() == OrderStatus.PENDING_PAYMENT) {
                userRateLimitPort.markPendingPayment(key, order.ticketId(), order.orderId(), order.paymentId(),
                        order.payExpireTime(), now);
            }
        } catch (RuntimeException ignored) {
            // Best-effort cache heal.
        }
    }

    private void safeCommitQueuedHold(BusinessKey key, long ticketId) {
        try {
            userRateLimitPort.commitQueuedHold(key, ticketId);
        } catch (RuntimeException ignored) {
            // Consumer will promote INFLIGHT -> PENDING_PAYMENT/PAID when order commits.
        }
    }

    private void safeReleaseQueuedHold(BusinessKey key, long ticketId) {
        try {
            userRateLimitPort.releaseQueuedHold(key, ticketId);
        } catch (RuntimeException ignored) {
            // 30s INFLIGHT / 180s QUEUED TTL safety net expires temporary hold if Redis transiently failed.
        }
    }

    private void safeRollbackAfterQueueFailure(BusinessKey key, long ticketId) {
        try {
            quotaReservationPort.rollbackReservation(key.campaignId(), key.skuId(), ticketId);
        } catch (RuntimeException ignored) {
            // ReservationRecoveryJob will reclaim after 5s.
        }
        safeReleaseQueuedHold(key, ticketId);
        try {
            ticketCachePort.delete(ticketId);
        } catch (RuntimeException ignored) {
            // Ticket expires automatically.
        }
    }

    private static Long tryParseLong(String s) {
        try {
            return Long.parseLong(s);
        } catch (NumberFormatException ex) {
            return null;
        }
    }
}
