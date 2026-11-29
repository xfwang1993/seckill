package com.xfwang1993.seckill.application.purchase;

import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.application.port.PurchaseQueuePort;
import com.xfwang1993.seckill.application.port.QuotaReservationPort;
import com.xfwang1993.seckill.application.port.TicketCachePort;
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
 * after {@code kill -9} or MQ interruption (US14, T080, NFR-8, AC-5).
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
        this.metricsPort = Objects.requireNonNull(metricsPort);
        this.idGenerator = Objects.requireNonNull(idGenerator);
        this.clock = Objects.requireNonNull(clock);
    }

    public int execute() {
        Instant now = clock.instant();
        List<QuotaReservationPort.StaleReservation> staleList =
                quotaReservationPort.findStaleReservations(now.minus(STALE_THRESHOLD));
        metricsPort.updateBacklogGauge("reservation_stale", staleList.size());

        int handled = 0;
        for (QuotaReservationPort.StaleReservation resv : staleList) {
            BusinessKey key = new BusinessKey(resv.userId(), resv.campaignId(), resv.skuId());
            Optional<SeckillOrder> existingOrder = orderRepository.findByTicketId(resv.ticketId());
            if (existingOrder.isPresent()) {
                SeckillOrder order = existingOrder.get();
                Instant finAt = order.paymentCreatedAt() != null ? order.paymentCreatedAt() : order.createdAt();
                ticketCachePort.putTerminal(PurchaseTicketView.succeeded(
                        order.ticketId(), order.userId(), order.campaignId(), order.skuId(),
                        order.orderId(), order.paymentId(), order.status(),
                        order.createdAt(), finAt
                ), TERMINAL_TICKET_TTL);
                if (order.status() == OrderStatus.PENDING_PAYMENT) {
                    userRateLimitPort.markPendingPayment(key, order.ticketId(), order.orderId(), order.paymentId());
                }
                quotaReservationPort.removeReservation(resv.campaignId(), resv.skuId(), resv.ticketId());
                handled++;
                continue;
            }

            Optional<Campaign> campaignOpt = campaignRepository.findById(resv.campaignId());
            if (campaignOpt.isPresent() && campaignOpt.get().statusAt(now) == CampaignStatus.IN_PROGRESS) {
                purchaseQueuePort.publishOrderCreateSync(new PurchaseQueuePort.OrderCreateMessage(
                        resv.ticketId(), resv.userId(), resv.campaignId(), resv.skuId(),
                        resv.reservedAt(), "recovery-" + resv.ticketId()
                ));
                handled++;
            } else {
                boolean firstFailure = auditEventRepository.saveIgnore(new AuditEvent(
                        idGenerator.nextId(),
                        resv.campaignId(),
                        resv.skuId(),
                        0L,
                        resv.userId(),
                        AuditEventType.POST_QUEUE_FAILED,
                        0,
                        Long.toString(resv.ticketId()),
                        BusinessErrorCode.ACTIVITY_ENDED.name(),
                        "RESERVATION_RECOVERY",
                        now
                ));
                quotaReservationPort.rollbackReservation(resv.campaignId(), resv.skuId(), resv.ticketId());
                userRateLimitPort.releaseQueuedHold(key, resv.ticketId());
                ticketCachePort.putTerminal(PurchaseTicketView.failed(
                        Long.toString(resv.ticketId()),
                        resv.userId(),
                        resv.campaignId(),
                        resv.skuId(),
                        BusinessErrorCode.ACTIVITY_ENDED,
                        BusinessErrorCode.ACTIVITY_ENDED.defaultMessage(),
                        resv.reservedAt(),
                        now
                ), TERMINAL_TICKET_TTL);
                if (firstFailure) metricsPort.recordPurchaseFinalized(false);
                handled++;
            }
        }
        return handled;
    }
}
