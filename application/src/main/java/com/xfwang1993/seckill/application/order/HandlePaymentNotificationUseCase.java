package com.xfwang1993.seckill.application.order;

import com.xfwang1993.seckill.application.port.OrderAsyncEventPort;
import com.xfwang1993.seckill.application.port.PaymentGatewayPort;
import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.application.port.TicketCachePort;
import com.xfwang1993.seckill.application.port.TransactionTemplatePort;
import com.xfwang1993.seckill.application.port.UserRateLimitPort;
import com.xfwang1993.seckill.domain.audit.AuditEvent;
import com.xfwang1993.seckill.domain.audit.AuditEventRepository;
import com.xfwang1993.seckill.domain.audit.AuditEventType;
import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.campaign.CampaignRepository;
import com.xfwang1993.seckill.domain.order.CancelReason;
import com.xfwang1993.seckill.domain.order.OrderStatus;
import com.xfwang1993.seckill.domain.order.RefundReason;
import com.xfwang1993.seckill.domain.order.SeckillOrder;
import com.xfwang1993.seckill.domain.order.SeckillOrderRepository;
import com.xfwang1993.seckill.domain.purchase.PurchaseTicketView;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.BusinessKey;
import com.xfwang1993.seckill.domain.shared.DomainException;
import com.xfwang1993.seckill.domain.shared.IdGenerator;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/**
 * Payment asynchronous callback use case handling all 6 conflict/idempotency branches of BR-15
 * (US12, FR-10, AC-8, AC-9, AC-12, AC-24, AC-27, F9).
 */
public final class HandlePaymentNotificationUseCase {

    private static final Duration TICKET_TTL = Duration.ofMinutes(10);

    public enum EventType {
        PAID,
        FAILED
    }

    public record Command(
            String paymentId,
            long orderId,
            EventType eventType,
            BigDecimal paidAmount,
            Instant eventTime
    ) {
    }

    private final SeckillOrderRepository orderRepository;
    private final CampaignRepository campaignRepository;
    private final AuditEventRepository auditEventRepository;
    private final CancelOrderUseCase cancelOrderUseCase;
    private final ExecuteRefundUseCase executeRefundUseCase;
    private final UserRateLimitPort userRateLimitPort;
    private final TicketCachePort ticketCachePort;
    private final OrderAsyncEventPort orderAsyncEventPort;
    private final TransactionTemplatePort transactionTemplate;
    private final PurchaseMetricsPort metricsPort;
    private final IdGenerator idGenerator;
    private final Clock clock;

    public HandlePaymentNotificationUseCase(
            SeckillOrderRepository orderRepository,
            CampaignRepository campaignRepository,
            AuditEventRepository auditEventRepository,
            CancelOrderUseCase cancelOrderUseCase,
            ExecuteRefundUseCase executeRefundUseCase,
            UserRateLimitPort userRateLimitPort,
            TicketCachePort ticketCachePort,
            OrderAsyncEventPort orderAsyncEventPort,
            TransactionTemplatePort transactionTemplate,
            PurchaseMetricsPort metricsPort,
            IdGenerator idGenerator,
            Clock clock) {
        this.orderRepository = Objects.requireNonNull(orderRepository);
        this.campaignRepository = Objects.requireNonNull(campaignRepository);
        this.auditEventRepository = Objects.requireNonNull(auditEventRepository);
        this.cancelOrderUseCase = Objects.requireNonNull(cancelOrderUseCase);
        this.executeRefundUseCase = Objects.requireNonNull(executeRefundUseCase);
        this.userRateLimitPort = Objects.requireNonNull(userRateLimitPort);
        this.ticketCachePort = Objects.requireNonNull(ticketCachePort);
        this.orderAsyncEventPort = Objects.requireNonNull(orderAsyncEventPort);
        this.transactionTemplate = Objects.requireNonNull(transactionTemplate);
        this.metricsPort = Objects.requireNonNull(metricsPort);
        this.idGenerator = Objects.requireNonNull(idGenerator);
        this.clock = Objects.requireNonNull(clock);
    }

    public void execute(Command command) {
        if (command == null || command.paymentId() == null || command.paymentId().isBlank()
                || command.orderId() <= 0 || command.eventType() == null) {
            throw DomainException.invalidParameter("notification", "支付回调报文不完整");
        }

        SeckillOrder existing = orderRepository.findById(command.orderId()).orElse(null);
        if (existing == null) {
            metricsPort.recordCallbackRejected("order_not_found");
            throw new DomainException(BusinessErrorCode.ORDER_NOT_FOUND, "支付回调对应订单不存在");
        }

        Instant effectiveEventTime = command.eventTime() != null ? command.eventTime() : clock.instant();
        if (command.eventType() == EventType.FAILED) {
            // FR-10.5 / AC-24: Payment failure cancels PENDING_PAYMENT order and restores local stock.
            if (existing.status() == OrderStatus.PENDING_PAYMENT) {
                cancelOrderUseCase.executeCancelCas(existing.orderId(), CancelReason.PAYMENT_FAILED);
            }
            return;
        }

        // EventType.PAID: record paidAmount without rejecting mismatches (FR-10.7 / C-14).
        boolean won = promoteToPaidCas(existing, command.paymentId(), effectiveEventTime, command.paidAmount());
        if (won) {
            return;
        }

        // CAS lost: re-read authoritative order state to adjudicate BR-15 conflict.
        SeckillOrder latest = orderRepository.findById(command.orderId()).orElse(existing);
        if (latest.status() == OrderStatus.PAID) {
            if (command.paymentId().equals(latest.paymentId())) {
                // Idempotent duplicate callback for same paymentId (AC-8).
                return;
            }
            // BR-15 ③: Duplicate payment with a different paymentId -> keep order PAID, refund extra paymentId.
            executeRefundUseCase.initiateAndExecute(latest.orderId(), command.paymentId(), RefundReason.DUPLICATE_PAYMENT);
        } else if (latest.status() == OrderStatus.CANCELED) {
            // FR-10.3 / AC-9 / AC-12: Late payment on canceled order -> refund without restoring quota or deducting stock.
            executeRefundUseCase.initiateAndExecute(latest.orderId(), command.paymentId(), RefundReason.LATE_PAYMENT_AFTER_CANCEL);
        }
    }

    /**
     * Promotes a {@code PENDING_PAYMENT} order to {@code PAID} based on live payment query (FR-11.2 / AC-6 B)
     * or L2/L3 payment reconciliation (P1 auto-heal).
     */
    public boolean promoteFromRemotePaid(SeckillOrder order, PaymentGatewayPort.PaymentStatusSnapshot snapshot) {
        Instant paidAt = snapshot.paidAt() != null ? snapshot.paidAt() : clock.instant();
        return promoteToPaidCas(order, snapshot.paymentId(), paidAt, snapshot.paidAmount());
    }

    public boolean promoteToPaidCas(SeckillOrder order, String paymentId, Instant paidAt, BigDecimal paidAmount) {
        Instant now = clock.instant();
        return transactionTemplate.executeInTransaction(() -> {
            boolean transitioned = orderRepository.casTransitionToPaid(order.orderId(), paymentId, paidAt, paidAmount, now);
            if (!transitioned) {
                return false;
            }
            if (!campaignRepository.confirmPaidStock(order.campaignId(), order.skuId())) {
                throw new IllegalStateException("Paid order has no pending stock to confirm");
            }
            transactionTemplate.registerAfterCommit(() -> {
                refreshRedisPaidBestEffort(order, paymentId, now);
                emitPaidAudit(order, paymentId, now);
                try {
                    orderAsyncEventPort.publishChannelDeduct(
                            order.orderId(), order.campaignId(), order.skuId(), paidAt, Duration.ZERO);
                } catch (RuntimeException ignored) {
                    // Sparse scan (seckill_order_async_compensate) guarantees convergence when MQ is down.
                }
            });
            return true;
        });
    }

    private void refreshRedisPaidBestEffort(SeckillOrder order, String paymentId, Instant now) {
        BusinessKey key = new BusinessKey(order.userId(), order.campaignId(), order.skuId());
        Instant campaignEndTime = campaignRepository.findById(order.campaignId())
                .map(Campaign::endTime)
                .orElse(now);
        try {
            // F9: PAID bk TTL = max(7d, campaign.endTime - now + 24h).
            userRateLimitPort.markPaid(key, order.ticketId(), order.orderId(), paymentId, campaignEndTime, now);
        } catch (RuntimeException ignored) {
            // Best-effort refresh.
        }
        try {
            Instant finAt = order.paymentCreatedAt() != null ? order.paymentCreatedAt() : order.createdAt();
            ticketCachePort.putTerminal(PurchaseTicketView.succeeded(
                    order.ticketId(), order.userId(), order.campaignId(), order.skuId(),
                    order.orderId(), paymentId, OrderStatus.PAID,
                    order.createdAt(), finAt
            ), TICKET_TTL);
        } catch (RuntimeException ignored) {
            // Best-effort refresh.
        }
    }

    private void emitPaidAudit(SeckillOrder order, String paymentId, Instant now) {
        AuditEvent event = new AuditEvent(
                idGenerator.nextId(), order.campaignId(), order.skuId(), order.orderId(), order.userId(),
                AuditEventType.ORDER_PAID, 0, paymentId, "PAID", "PAYMENT_CALLBACK", now
        );
        try {
            orderAsyncEventPort.publishAuditEvent(event);
        } catch (RuntimeException ex) {
            auditEventRepository.saveIgnore(event);
        }
    }
}
