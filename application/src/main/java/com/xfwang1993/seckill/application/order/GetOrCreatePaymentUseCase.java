package com.xfwang1993.seckill.application.order;

import com.xfwang1993.seckill.application.port.PaymentGatewayPort;
import com.xfwang1993.seckill.application.port.TicketCachePort;
import com.xfwang1993.seckill.application.port.TransactionTemplatePort;
import com.xfwang1993.seckill.application.port.UserRateLimitPort;
import com.xfwang1993.seckill.domain.order.OrderStatus;
import com.xfwang1993.seckill.domain.order.PaymentSyncState;
import com.xfwang1993.seckill.domain.order.SeckillOrder;
import com.xfwang1993.seckill.domain.order.SeckillOrderRepository;
import com.xfwang1993.seckill.domain.purchase.PurchaseTicketView;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.BusinessKey;
import com.xfwang1993.seckill.domain.shared.DomainException;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

/**
 * Use case for retrieving an existing payment order or idempotently compensating a missing one,
 * resetting {@code payExpireTime = createdAt + 15m} upon late creation (US9, FR-9.2..9.5, AC-22).
 */
public final class GetOrCreatePaymentUseCase {

    private static final Duration TICKET_TTL = Duration.ofMinutes(10);

    private final SeckillOrderRepository orderRepository;
    private final PaymentGatewayPort paymentGatewayPort;
    private final TicketCachePort ticketCachePort;
    private final UserRateLimitPort userRateLimitPort;
    private final TransactionTemplatePort transactionTemplate;
    private final Clock clock;

    public GetOrCreatePaymentUseCase(
            SeckillOrderRepository orderRepository,
            PaymentGatewayPort paymentGatewayPort,
            TicketCachePort ticketCachePort,
            UserRateLimitPort userRateLimitPort,
            TransactionTemplatePort transactionTemplate,
            Clock clock) {
        this.orderRepository = Objects.requireNonNull(orderRepository);
        this.paymentGatewayPort = Objects.requireNonNull(paymentGatewayPort);
        this.ticketCachePort = Objects.requireNonNull(ticketCachePort);
        this.userRateLimitPort = Objects.requireNonNull(userRateLimitPort);
        this.transactionTemplate = Objects.requireNonNull(transactionTemplate);
        this.clock = Objects.requireNonNull(clock);
    }

    public record PaymentInfo(long orderId, String paymentId, Instant payExpireTime) {
    }

    public PaymentInfo execute(String userId, long orderId) {
        if (userId == null || userId.isBlank()) {
            throw new DomainException(BusinessErrorCode.UNAUTHENTICATED);
        }
        if (orderId <= 0) {
            throw DomainException.invalidParameter("orderId", "订单 ID 必须为正整数");
        }
        SeckillOrder order = orderRepository.findById(orderId)
                .orElseThrow(() -> new DomainException(BusinessErrorCode.ORDER_NOT_FOUND));
        order.requireOwnedBy(userId);

        Instant now = clock.instant();
        if (order.status() != OrderStatus.PENDING_PAYMENT) {
            throw DomainException.invalidState("仅待支付订单支持获取或创建支付单", order.status().name());
        }
        if (order.isPayExpiredAt(now)) {
            throw DomainException.invalidState("订单已超过支付截止时间", "EXPIRED");
        }
        if (order.paymentId() != null) {
            return new PaymentInfo(order.orderId(), order.paymentId(), order.payExpireTime());
        }

        if (!transactionTemplate.executeInTransaction(() -> orderRepository.markPaymentRpcAmbiguous(orderId, clock.instant()))) {
            SeckillOrder latest = orderRepository.findById(orderId).orElse(order);
            if (latest.status() == OrderStatus.PENDING_PAYMENT && !latest.isPayExpiredAt(clock.instant()) && latest.paymentId() != null) {
                return new PaymentInfo(orderId, latest.paymentId(), latest.payExpireTime());
            }
            throw DomainException.invalidState("订单状态已变化，无法获取支付单",
                    latest.isPayExpiredAt(clock.instant()) ? "EXPIRED" : latest.status().name());
        }
        PaymentGatewayPort.CreatePaymentResult created;
        try {
            created = paymentGatewayPort.createPayment(
                    order.orderId(), order.userId(), order.skuId(), SeckillOrder.FIXED_QUANTITY);
        } catch (RuntimeException ex) {
            throw new DomainException(BusinessErrorCode.PAYMENT_UNAVAILABLE, BusinessErrorCode.PAYMENT_UNAVAILABLE.defaultMessage(), ex);
        }

        Instant newExpire = created.createdAt().plus(SeckillOrder.PAYMENT_WINDOW);
        Instant updateNow = clock.instant();
        boolean updated = transactionTemplate.executeInTransaction(() ->
                orderRepository.markPaymentCreated(order.orderId(), created.paymentId(), created.createdAt(), newExpire, updateNow));
        SeckillOrder latest = orderRepository.findById(order.orderId()).orElse(order);
        refreshRedisBestEffort(latest);
        if (latest.status() != OrderStatus.PENDING_PAYMENT) {
            throw DomainException.invalidState("订单状态已变更，无法获取支付单", latest.status().name());
        }
        if ((!updated && latest.paymentId() == null) || latest.isPayExpiredAt(clock.instant())) {
            throw DomainException.invalidState("订单状态已变更，无法获取支付单",
                    latest.isPayExpiredAt(clock.instant()) ? "EXPIRED" : latest.status().name());
        }
        return new PaymentInfo(latest.orderId(), latest.paymentId() != null ? latest.paymentId() : created.paymentId(),
                latest.payExpireTime() != null ? latest.payExpireTime() : newExpire);
    }

    /**
     * Async compensation entry point invoked by {@code PaymentCreateConsumer} and {@code OrderAsyncCompensateJob}.
     * Performs live-state pruning (Gap #4): abandons canceled/expired orders immediately, and idempotently backfills
     * {@code payment_created_at} + {@code pay_expire_time} if a {@code PAID} callback arrived before the create receipt (T098).
     *
     * @return true if completed/pruned (no further retry needed), false if transient failure requires retry
     */
    public boolean compensateAsync(long orderId) {
        Optional<SeckillOrder> orderOpt = orderRepository.findById(orderId);
        if (orderOpt.isEmpty()) {
            return true;
        }
        SeckillOrder order = orderOpt.get();
        Instant now = clock.instant();
        if (order.paymentCreatedAt() != null) {
            return true;
        }
        if (order.status() == OrderStatus.PAID && order.paymentId() != null) {
            // T098: PAID callback beat CreatePayment receipt — idempotently backfill payment_created_at & pay_expire_time.
            try {
                PaymentGatewayPort.CreatePaymentResult created = paymentGatewayPort.createPayment(
                        order.orderId(), order.userId(), order.skuId(), SeckillOrder.FIXED_QUANTITY);
                if (created != null && created.createdAt() != null && order.paymentId().equals(created.paymentId())) {
                    Instant newExpire = created.createdAt().plus(SeckillOrder.PAYMENT_WINDOW);
                    Instant updateNow = clock.instant();
                    transactionTemplate.executeInTransactionWithoutResult(() ->
                            orderRepository.markPaymentCreated(order.orderId(), created.paymentId(), created.createdAt(), newExpire, updateNow));
                    orderRepository.findById(order.orderId()).ifPresent(this::refreshRedisBestEffort);
                } else if (order.paymentSyncState() == PaymentSyncState.PENDING) {
                    transactionTemplate.executeInTransactionWithoutResult(() ->
                            orderRepository.markPaymentSyncAbandoned(order.orderId(), clock.instant()));
                }
                return true;
            } catch (RuntimeException ex) {
                try {
                    transactionTemplate.executeInTransactionWithoutResult(() ->
                            orderRepository.touchUpdatedAt(order.orderId(), clock.instant()));
                } catch (RuntimeException ignored) {
                    // Best-effort cooldown touch.
                }
                return false;
            }
        }
        if (order.paymentId() != null || order.paymentSyncState() != PaymentSyncState.PENDING) {
            return true;
        }
        if (order.status() != OrderStatus.PENDING_PAYMENT || order.isPayExpiredAt(now)) {
            transactionTemplate.executeInTransactionWithoutResult(() ->
                    orderRepository.markPaymentSyncAbandoned(order.orderId(), now));
            return true;
        }
        if (!transactionTemplate.executeInTransaction(() -> orderRepository.markPaymentRpcAmbiguous(orderId, clock.instant()))) {
            return true;
        }
        try {
            PaymentGatewayPort.CreatePaymentResult created = paymentGatewayPort.createPayment(
                    order.orderId(), order.userId(), order.skuId(), SeckillOrder.FIXED_QUANTITY);
            Instant newExpire = created.createdAt().plus(SeckillOrder.PAYMENT_WINDOW);
            Instant updateNow = clock.instant();
            transactionTemplate.executeInTransactionWithoutResult(() ->
                    orderRepository.markPaymentCreated(order.orderId(), created.paymentId(), created.createdAt(), newExpire, updateNow));
            orderRepository.findById(order.orderId()).ifPresent(this::refreshRedisBestEffort);
            return true;
        } catch (RuntimeException ex) {
            try {
                transactionTemplate.executeInTransactionWithoutResult(() ->
                        orderRepository.touchUpdatedAt(order.orderId(), clock.instant()));
            } catch (RuntimeException ignored) {
                // Best-effort cooldown touch.
            }
            return false;
        }
    }

    private void refreshRedisBestEffort(SeckillOrder order) {
        BusinessKey key = new BusinessKey(order.userId(), order.campaignId(), order.skuId());
        Instant finAt = order.paymentCreatedAt() != null ? order.paymentCreatedAt() : order.createdAt();
        try {
            ticketCachePort.putTerminal(PurchaseTicketView.succeeded(
                    order.ticketId(), order.userId(), order.campaignId(), order.skuId(),
                    order.orderId(), order.paymentId(), order.status(),
                    order.createdAt(), finAt
            ), TICKET_TTL);
        } catch (RuntimeException ignored) {
            // MySQL fallback always has latest paymentId.
        }
        try {
            if (order.status() == OrderStatus.PENDING_PAYMENT) {
                userRateLimitPort.markPendingPayment(key, order.ticketId(), order.orderId(), order.paymentId(),
                        order.payExpireTime(), clock.instant());
            }
        } catch (RuntimeException ignored) {
            // Best-effort refresh.
        }
    }
}
