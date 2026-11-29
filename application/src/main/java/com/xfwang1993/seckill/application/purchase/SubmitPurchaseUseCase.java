package com.xfwang1993.seckill.application.purchase;

import com.xfwang1993.seckill.application.port.CampaignCachePort;
import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.application.port.PurchaseQueuePort;
import com.xfwang1993.seckill.application.port.QuotaReservationPort;
import com.xfwang1993.seckill.application.port.TicketCachePort;
import com.xfwang1993.seckill.application.port.UserRateLimitPort;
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
import java.util.Objects;
import java.util.Optional;

/**
 * High-concurrency purchase submission use case (US5, US7, BR-21, BR-13, F1, AC-1, AC-2, AC-3).
 *
 * <p>Evaluates {@code holdFlag = canAttemptReserve} before invoking Lua-1 ({@code user_ratelimit_and_dedup.lua})
 * so non-winning/fast-fail requests receive {@code PASSED_NO_HOLD} without locking {@code seckill:bk}
 * and receive a stateless HMAC-SHA256 signed {@code F1.*} ticket (zero DB/Redis/MQ writes).
 */
public final class SubmitPurchaseUseCase {

    private static final Duration QUEUED_TICKET_TTL = Duration.ofSeconds(300);
    private static final Duration WARMUP_POST_END_BUFFER = Duration.ofHours(24);

    private final CampaignRepository campaignRepository;
    private final SeckillOrderRepository orderRepository;
    private final CampaignCachePort campaignCachePort;
    private final UserRateLimitPort userRateLimitPort;
    private final QuotaReservationPort quotaReservationPort;
    private final TicketCachePort ticketCachePort;
    private final PurchaseQueuePort purchaseQueuePort;
    private final PurchaseMetricsPort metricsPort;
    private final SignedTicketCodec signedTicketCodec;
    private final IdGenerator idGenerator;
    private final Clock clock;

    public SubmitPurchaseUseCase(
            CampaignRepository campaignRepository,
            SeckillOrderRepository orderRepository,
            CampaignCachePort campaignCachePort,
            UserRateLimitPort userRateLimitPort,
            QuotaReservationPort quotaReservationPort,
            TicketCachePort ticketCachePort,
            PurchaseQueuePort purchaseQueuePort,
            PurchaseMetricsPort metricsPort,
            SignedTicketCodec signedTicketCodec,
            IdGenerator idGenerator,
            Clock clock) {
        this.campaignRepository = Objects.requireNonNull(campaignRepository);
        this.orderRepository = Objects.requireNonNull(orderRepository);
        this.campaignCachePort = Objects.requireNonNull(campaignCachePort);
        this.userRateLimitPort = Objects.requireNonNull(userRateLimitPort);
        this.quotaReservationPort = Objects.requireNonNull(quotaReservationPort);
        this.ticketCachePort = Objects.requireNonNull(ticketCachePort);
        this.purchaseQueuePort = Objects.requireNonNull(purchaseQueuePort);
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
                    BusinessErrorCode.DUPLICATE_REQUEST, BusinessErrorCode.DUPLICATE_REQUEST.defaultMessage(),
                    null, null, null
            );
        }

        public static Result duplicateOrder(String ticketId, SeckillOrder order) {
            return new Result(
                    ticketId, TicketStatus.SUCCEEDED, true,
                    BusinessErrorCode.DUPLICATE_REQUEST, BusinessErrorCode.DUPLICATE_REQUEST.defaultMessage(),
                    order.orderId(), order.paymentId(), order.status()
            );
        }

        public static Result duplicateFromBk(String ticketId, Long orderId, String paymentId, OrderStatus orderStatus) {
            return new Result(
                    ticketId,
                    orderId != null ? TicketStatus.SUCCEEDED : TicketStatus.QUEUED,
                    true,
                    BusinessErrorCode.DUPLICATE_REQUEST,
                    BusinessErrorCode.DUPLICATE_REQUEST.defaultMessage(),
                    orderId,
                    paymentId,
                    orderStatus
            );
        }
    }

    private record PreCheck(boolean canAttemptReserve, Campaign campaign, CampaignSku sku, BusinessErrorCode failCode, String failMessage) {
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

            // Step 1 (F1): Pre-evaluate holdFlag from local metadata + server clock + L1 stock indicator BEFORE Lua-1.
            PreCheck preCheck = evaluatePreCheck(command.campaignId(), trimmedSkuId, now);
            long candidateTicketId = preCheck.canAttemptReserve() ? idGenerator.nextId() : 0L;

            // Step 2: Atomic Lua-1 (5/s sliding window + seckill:bk dedup; writes bk ONLY if holdFlag == true).
            UserRateLimitPort.CheckResult check;
            try {
                check = userRateLimitPort.checkRateLimitAndDedup(businessKey, candidateTicketId, preCheck.canAttemptReserve(), now);
            } catch (RuntimeException ex) {
                metricsPort.recordLocalFaultRejection(command.campaignId(), command.skuId().trim(), clock.instant());
                metricsPort.recordPurchaseRequest("error", BusinessErrorCode.SYSTEM_BUSY.name());
                throw new DomainException(BusinessErrorCode.SYSTEM_BUSY, BusinessErrorCode.SYSTEM_BUSY.defaultMessage(), ex);
            }

            if (check.outcome() == UserRateLimitPort.Outcome.RATE_LIMITED) {
                metricResult = "rejected";
                metricsPort.recordPurchaseRequest("rejected", BusinessErrorCode.TOO_MANY_REQUESTS.name());
                throw new DomainException(BusinessErrorCode.TOO_MANY_REQUESTS);
            }

            if (check.outcome() == UserRateLimitPort.Outcome.DUPLICATE) {
                metricResult = "duplicate";
                metricsPort.recordPurchaseRequest("duplicate", BusinessErrorCode.DUPLICATE_REQUEST.name());
                return resolveDuplicateFromBk(businessKey, check.existingBusinessKeyValue());
            }

            // Step 3 (F1): Fast-fail path (PASSED_NO_HOLD) -> zero DB/Redis/MQ writes, sign stateless F1.* ticket.
            if (check.outcome() == UserRateLimitPort.Outcome.PASSED_NO_HOLD || !preCheck.canAttemptReserve()) {
                // Low-frequency cold fallback for post-end AC-2 duplicate check when Redis bk expired/evicted.
                if (preCheck.failCode() == BusinessErrorCode.ACTIVITY_ENDED || preCheck.failCode() == BusinessErrorCode.ACTIVITY_CANCELED) {
                    Optional<SeckillOrder> activeOrder = orderRepository.findActiveByBusinessKey(
                            businessKey.userId(), businessKey.campaignId(), businessKey.skuId());
                    if (activeOrder.isPresent()) {
                        metricResult = "duplicate";
                        metricsPort.recordPurchaseRequest("duplicate", BusinessErrorCode.DUPLICATE_REQUEST.name());
                        SeckillOrder order = activeOrder.get();
                        return Result.duplicateOrder(Long.toString(order.ticketId()), order);
                    }
                }
                String failedTicket = signedTicketCodec.signFailedTicket(
                        businessKey.userId(),
                        businessKey.campaignId(),
                        businessKey.skuId(),
                        preCheck.failCode(),
                        preCheck.failMessage(),
                        now
                );
                metricResult = "accepted";
                metricsPort.recordPurchaseRequest("accepted", preCheck.failCode().name());
                metricsPort.recordPurchaseFinalized(false);
                return Result.accepted(failedTicket);
            }

            // Step 4: Winning attempt path (holdFlag == true, bk = QUEUED:{candidateTicketId} acquired).
            QuotaReservationPort.ReserveResult reserve;
            try {
                ensureRedisStockWarmIfNeeded(preCheck.campaign(), preCheck.sku(), now);
                reserve = quotaReservationPort.reserveStock(
                        businessKey.campaignId(), businessKey.skuId(), candidateTicketId, businessKey.userId(), now);
            } catch (RuntimeException ex) {
                safeReleaseQueuedHold(businessKey, candidateTicketId);
                metricsPort.recordLocalFaultRejection(command.campaignId(), command.skuId().trim(), clock.instant());
                metricsPort.recordPurchaseRequest("error", BusinessErrorCode.SYSTEM_BUSY.name());
                throw new DomainException(BusinessErrorCode.SYSTEM_BUSY, BusinessErrorCode.SYSTEM_BUSY.defaultMessage(), ex);
            }

            if (!reserve.reserved()) {
                // Concurrent sell-out: release temporary bk hold immediately, sign stateless F1.* OUT_OF_STOCK ticket.
                safeReleaseQueuedHold(businessKey, candidateTicketId);
                campaignCachePort.evictStockIndicator(businessKey.campaignId(), businessKey.skuId());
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
                // Rollback Redis stock + reservation + bk + ticket immediately on MQ/Redis failure (zero zombie stock).
                safeRollbackAfterQueueFailure(businessKey, candidateTicketId);
                metricsPort.recordLocalFaultRejection(command.campaignId(), command.skuId().trim(), clock.instant());
                metricsPort.recordPurchaseRequest("error", BusinessErrorCode.SYSTEM_BUSY.name());
                throw new DomainException(BusinessErrorCode.SYSTEM_BUSY, BusinessErrorCode.SYSTEM_BUSY.defaultMessage(), ex);
            }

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
        Campaign campaign = campaignOpt.get();
        CampaignStatus status = campaign.statusAt(now);
        if (status == CampaignStatus.CANCELED) {
            return new PreCheck(false, campaign, null, BusinessErrorCode.ACTIVITY_CANCELED, BusinessErrorCode.ACTIVITY_CANCELED.defaultMessage());
        }
        if (status == CampaignStatus.NOT_STARTED) {
            String msg = "活动尚未开始，开始时间：" + campaign.startTime();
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
        StockIndicator indicator = campaignCachePort.getStockIndicator(
                campaignId,
                skuId,
                () -> quotaReservationPort.getCurrentStock(campaignId, skuId)
                        .stream()
                        .mapToObj(StockIndicator::fromRemainingStock)
                        .findFirst()
                        .orElseGet(() -> campaignRepository.findSku(campaignId, skuId)
                                .map(CampaignSku::stockIndicator)
                                .orElseGet(sku::stockIndicator))
        );
        if (indicator == StockIndicator.SOLD_OUT) {
            return new PreCheck(false, campaign, sku, BusinessErrorCode.OUT_OF_STOCK, BusinessErrorCode.OUT_OF_STOCK.defaultMessage());
        }
        return new PreCheck(true, campaign, sku, null, null);
    }

    private void ensureRedisStockWarmIfNeeded(Campaign campaign, CampaignSku sku, Instant now) {
        if (quotaReservationPort.getCurrentStock(campaign.campaignId(), sku.skuId()).isEmpty()) {
            CampaignSku freshSku = campaignRepository.findSku(campaign.campaignId(), sku.skuId()).orElse(sku);
            Duration ttl = Duration.between(now, campaign.endTime().plus(WARMUP_POST_END_BUFFER));
            if (ttl.isNegative() || ttl.isZero()) {
                ttl = WARMUP_POST_END_BUFFER;
            }
            quotaReservationPort.warmupStock(campaign.campaignId(), sku.skuId(), freshSku.remainingStock(), ttl);
        }
    }

    private Result resolveDuplicateFromBk(BusinessKey businessKey, String bkValue) {
        if (bkValue == null || bkValue.isBlank()) {
            return orderRepository.findActiveByBusinessKey(businessKey.userId(), businessKey.campaignId(), businessKey.skuId())
                    .map(o -> Result.duplicateOrder(Long.toString(o.ticketId()), o))
                    .orElseGet(() -> Result.duplicateQueued("0"));
        }
        String[] parts = bkValue.split(":", -1);
        String state = parts[0];
        String origTicketId = parts.length > 1 ? parts[1] : "";
        if ("QUEUED".equals(state)) {
            Optional<SeckillOrder> activeOrder = orderRepository.findActiveByBusinessKey(
                    businessKey.userId(), businessKey.campaignId(), businessKey.skuId());
            if (activeOrder.isPresent()) {
                return Result.duplicateOrder(Long.toString(activeOrder.get().ticketId()), activeOrder.get());
            }
            return Result.duplicateQueued(origTicketId);
        }
        Optional<SeckillOrder> activeOrder = orderRepository.findActiveByBusinessKey(
                businessKey.userId(), businessKey.campaignId(), businessKey.skuId());
        if (activeOrder.isPresent()) {
            return Result.duplicateOrder(Long.toString(activeOrder.get().ticketId()), activeOrder.get());
        }
        Long orderId = (parts.length > 2 && !parts[2].isBlank()) ? tryParseLong(parts[2]) : null;
        String paymentId = (parts.length > 3 && !parts[3].isBlank()) ? parts[3] : null;
        OrderStatus orderStatus = "PAID".equals(state) ? OrderStatus.PAID : OrderStatus.PENDING_PAYMENT;
        return Result.duplicateFromBk(origTicketId, orderId, paymentId, orderStatus);
    }

    private void safeReleaseQueuedHold(BusinessKey key, long ticketId) {
        try {
            userRateLimitPort.releaseQueuedHold(key, ticketId);
        } catch (RuntimeException ignored) {
            // 180s TTL safety net will expire temporary hold if Redis transiently failed.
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
