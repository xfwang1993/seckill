package com.xfwang1993.seckill.infrastructure.standalone;

import com.xfwang1993.seckill.application.port.OrderAsyncEventPort;
import com.xfwang1993.seckill.application.port.PurchaseQueuePort;
import com.xfwang1993.seckill.application.port.QuotaReservationPort;
import com.xfwang1993.seckill.application.port.TicketCachePort;
import com.xfwang1993.seckill.application.port.UserRateLimitPort;
import com.xfwang1993.seckill.domain.audit.AuditEvent;
import com.xfwang1993.seckill.domain.audit.AuditEventRepository;
import com.xfwang1993.seckill.domain.order.CancelReason;
import com.xfwang1993.seckill.domain.order.ChannelDeductStatus;
import com.xfwang1993.seckill.domain.order.OrderStatus;
import com.xfwang1993.seckill.domain.order.PaymentSyncState;
import com.xfwang1993.seckill.domain.order.RefundStatus;
import com.xfwang1993.seckill.domain.order.SeckillOrder;
import com.xfwang1993.seckill.domain.order.SeckillOrderRepository;
import com.xfwang1993.seckill.domain.purchase.PurchaseTicketView;
import com.xfwang1993.seckill.domain.shared.BusinessKey;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import static com.xfwang1993.seckill.infrastructure.standalone.StandaloneTransactionAdapter.locked;

/**
 * Thread-safe in-memory standalone adapter implementing order/refund/audit/reconciliation persistence,
 * Redis Lua semantics (precision 1000ms 5/s sliding window, conditional {@code holdFlag} bk hold,
 * stock/reservation/restored ledger, winning ticket cache), and in-process async queue dispatch.
 */
public final class StandaloneOrderAndQuotaAdapter implements
        SeckillOrderRepository,
        UserRateLimitPort,
        QuotaReservationPort,
        TicketCachePort,
        PurchaseQueuePort,
        OrderAsyncEventPort {

    private static final int RATE_LIMIT_MAX = 5;
    private static final long RATE_LIMIT_WINDOW_MS = 1000L;
    private static final Duration INFLIGHT_HOLD_TTL = Duration.ofSeconds(30);
    private static final Duration QUEUED_HOLD_TTL = Duration.ofSeconds(180);
    private static final Duration MIN_PENDING_PAYMENT_TTL = Duration.ofMinutes(60);
    private static final Duration PENDING_PAYMENT_GRACE = Duration.ofMinutes(30);

    private record TimedValue(String value, Instant expiresAt) {
        boolean isExpired(Instant now) {
            return expiresAt != null && !now.isBefore(expiresAt);
        }
    }

    private record TimedTicket(PurchaseTicketView view, Instant expiresAt) {
        boolean isExpired(Instant now) {
            return expiresAt != null && !now.isBefore(expiresAt);
        }
    }

    private final Clock clock;
    private final AuditEventRepository auditEventRepository;

    // Order table
    private final Map<Long, SeckillOrder> ordersById = new ConcurrentHashMap<>();
    private final Map<Long, Long> orderIdByTicketId = new ConcurrentHashMap<>();
    private final Map<String, Long> activeOrderIdByBizKey = new ConcurrentHashMap<>();

    // Redis-equivalent hot structures
    private final Map<String, Deque<Long>> rateLimitWindows = new ConcurrentHashMap<>();
    private final Map<String, Object> userLocks = new ConcurrentHashMap<>();
    private final Map<String, TimedValue> businessKeys = new ConcurrentHashMap<>();
    private final Map<String, Integer> redisStocks = new ConcurrentHashMap<>();
    private final Map<String, Map<Long, StaleReservation>> reservations = new ConcurrentHashMap<>();
    private final Map<String, Set<Long>> restoredOrderIds = new ConcurrentHashMap<>();
    private final Map<String, Object> skuLocks = new ConcurrentHashMap<>();
    private final Map<Long, TimedTicket> winningTickets = new ConcurrentHashMap<>();

    // Fault-injection & dispatch hooks
    private final AtomicBoolean redisUnavailable = new AtomicBoolean(false);
    private final AtomicBoolean mqUnavailable = new AtomicBoolean(false);
    private volatile Consumer<OrderCreateMessage> orderCreateHandler;
    private volatile Consumer<Long> channelDeductHandler;
    private volatile Consumer<Long> paymentCreateHandler;
    private volatile Consumer<Long> redisSyncHandler;

    public StandaloneOrderAndQuotaAdapter(Clock clock, AuditEventRepository auditEventRepository) {
        this.clock = Objects.requireNonNull(clock);
        this.auditEventRepository = Objects.requireNonNull(auditEventRepository);
    }

    public void setRedisUnavailable(boolean unavailable) {
        this.redisUnavailable.set(unavailable);
    }

    public void setMqUnavailable(boolean unavailable) {
        this.mqUnavailable.set(unavailable);
    }

    public void setOrderCreateHandler(Consumer<OrderCreateMessage> handler) {
        this.orderCreateHandler = handler;
    }

    public void setChannelDeductHandler(Consumer<Long> handler) {
        this.channelDeductHandler = handler;
    }

    public void setPaymentCreateHandler(Consumer<Long> handler) {
        this.paymentCreateHandler = handler;
    }

    public void setRedisSyncHandler(Consumer<Long> handler) {
        this.redisSyncHandler = handler;
    }

    public void setRawRedisStockForTest(long campaignId, String skuId, int stock) {
        redisStocks.put(skuKey(campaignId, skuId), stock);
    }

    public void putRawReservationForTest(StaleReservation reservation) {
        reservations.computeIfAbsent(skuKey(reservation.campaignId(), reservation.skuId()), k -> new ConcurrentHashMap<>())
                .put(reservation.ticketId(), reservation);
    }

    // ==================== SeckillOrderRepository ====================

    @Override
    public InsertResult insert(SeckillOrder order) {
        return locked(() -> {
            if (orderIdByTicketId.containsKey(order.ticketId())) {
                return InsertResult.DUPLICATE_TICKET;
            }
            String activeKey = activeBizKey(order.userId(), order.campaignId(), order.skuId());
            if (order.activeKey() == 0L && activeOrderIdByBizKey.containsKey(activeKey)) {
                return InsertResult.DUPLICATE_ACTIVE_BIZ_KEY;
            }
            StandaloneTransactionAdapter.put(ordersById, order.orderId(), order);
            StandaloneTransactionAdapter.put(orderIdByTicketId, order.ticketId(), order.orderId());
            if (order.activeKey() == 0L) {
                StandaloneTransactionAdapter.put(activeOrderIdByBizKey, activeKey, order.orderId());
            }
            return InsertResult.INSERTED;
        });
    }

    @Override
    public Optional<SeckillOrder> findById(long orderId) {
        return locked(() -> Optional.ofNullable(ordersById.get(orderId)));
    }

    @Override
    public Optional<SeckillOrder> findByTicketId(long ticketId) {
        return locked(() -> {
            Long oid = orderIdByTicketId.get(ticketId);
            return oid == null ? Optional.empty() : Optional.ofNullable(ordersById.get(oid));
        });
    }

    @Override
    public Optional<SeckillOrder> findActiveByBusinessKey(String userId, long campaignId, String skuId) {
        return locked(() -> {
            Long oid = activeOrderIdByBizKey.get(activeBizKey(userId, campaignId, skuId));
            return oid == null ? Optional.empty() : Optional.ofNullable(ordersById.get(oid));
        });
    }

    @Override
    public Optional<SeckillOrder> findByPaymentId(String paymentId) {
        return locked(() -> ordersById.values().stream()
                .filter(o -> paymentId.equals(o.paymentId()))
                .findFirst());
    }

    @Override
    public List<SeckillOrder> findPageByUserId(String userId, long offset, int limit) {
        return locked(() -> ordersById.values().stream()
                .filter(o -> userId.equals(o.userId()))
                .sorted(Comparator.comparing(SeckillOrder::createdAt).reversed()
                        .thenComparing(Comparator.comparingLong(SeckillOrder::orderId).reversed()))
                .skip(offset)
                .limit(limit)
                .toList());
    }

    @Override
    public long countByUserId(String userId) {
        return locked(() -> ordersById.values().stream().filter(o -> userId.equals(o.userId())).count());
    }

    @Override
    public boolean markPaymentCreated(long orderId, String paymentId, Instant paymentCreatedAt, Instant payExpireTime, Instant updatedAt) {
        return locked(() -> {
            SeckillOrder cur = ordersById.get(orderId);
            if (cur == null || cur.paymentCreatedAt() != null) {
                return false;
            }
            boolean canSetPending = cur.status() == OrderStatus.PENDING_PAYMENT
                    && cur.paymentId() == null
                    && paymentCreatedAt.isBefore(cur.payExpireTime());
            boolean canBackfillPaid = cur.status() == OrderStatus.PAID
                    && paymentId.equals(cur.paymentId());
            if (!canSetPending && !canBackfillPaid) {
                return false;
            }
            StandaloneTransactionAdapter.put(ordersById, orderId, cur.withPaymentCreated(paymentId, paymentCreatedAt, updatedAt));
            return true;
        });
    }

    @Override
    public boolean markPaymentRpcAmbiguous(long orderId, Instant updatedAt) {
        return locked(() -> {
            SeckillOrder cur = ordersById.get(orderId);
            if (cur == null || cur.status() != OrderStatus.PENDING_PAYMENT || cur.paymentId() != null
                    || cur.paymentSyncState() != PaymentSyncState.PENDING || cur.isPayExpiredAt(updatedAt)) {
                return false;
            }
            StandaloneTransactionAdapter.put(ordersById, orderId, cur.withPaymentRpcAmbiguous(updatedAt));
            return true;
        });
    }

    @Override
    public boolean markPaymentSyncAbandoned(long orderId, Instant updatedAt) {
        return locked(() -> {
            SeckillOrder cur = ordersById.get(orderId);
            if (cur == null || cur.paymentSyncState() != PaymentSyncState.PENDING) {
                return false;
            }
            StandaloneTransactionAdapter.put(ordersById, orderId, new SeckillOrder(
                    cur.orderId(), cur.ticketId(), cur.userId(), cur.campaignId(), cur.skuId(),
                    cur.quantity(), cur.activityPrice(), cur.status(), cur.activeKey(),
                    cur.paymentId(), cur.paymentCreatedAt(), cur.payExpireTime(),
                    cur.paidAt(), cur.paidEventTime(), cur.paidAmount(), cur.cancelReason(), cur.canceledAt(),
                    cur.refundStatus(), PaymentSyncState.ABANDONED, cur.paymentRpcAmbiguous(),
                    cur.channelDeductStatus(), cur.redisSynced(), cur.version() + 1, cur.createdAt(), updatedAt
            ));
            return true;
        });
    }

    @Override
    public boolean casTransitionToPaid(
            long orderId,
            String paymentId,
            Instant paidAt,
            Instant paidEventTime,
            BigDecimal paidAmount,
            Instant updatedAt) {
        return locked(() -> {
            SeckillOrder cur = ordersById.get(orderId);
            if (cur == null || cur.status() != OrderStatus.PENDING_PAYMENT) {
                return false;
            }
            StandaloneTransactionAdapter.put(ordersById, orderId, cur.withPaid(paymentId, paidAt, paidEventTime, paidAmount, updatedAt));
            return true;
        });
    }

    @Override
    public boolean casTransitionToCanceled(long orderId, CancelReason reason, Instant canceledAt, Instant updatedAt) {
        return locked(() -> {
            if (reason == CancelReason.TIMEOUT) {
                SeckillOrder current = ordersById.get(orderId);
                if (current == null || !current.isPayExpiredAt(canceledAt)) return false;
            }
            return cancelPending(orderId, reason, canceledAt);
        });
    }

    @Override
    public boolean casCancelVerifiedTimeout(long orderId, long verifiedVersion, Instant now) {
        return locked(() -> {
            SeckillOrder current = ordersById.get(orderId);
            return current != null && current.version() == verifiedVersion && current.isPayExpiredAt(now)
                    && cancelPending(orderId, CancelReason.TIMEOUT, now);
        });
    }

    private boolean cancelPending(long orderId, CancelReason reason, Instant canceledAt) {
        SeckillOrder cur = ordersById.get(orderId);
        if (cur == null || cur.status() != OrderStatus.PENDING_PAYMENT) {
            return false;
        }
        SeckillOrder next = cur.withCanceled(reason, canceledAt);
        StandaloneTransactionAdapter.put(ordersById, orderId, next);
        StandaloneTransactionAdapter.remove(activeOrderIdByBizKey, activeBizKey(cur.userId(), cur.campaignId(), cur.skuId()), orderId);
        return true;
    }

    @Override
    public boolean casMarkChannelDeductSucceeded(long orderId, Instant updatedAt) {
        return locked(() -> {
            SeckillOrder cur = ordersById.get(orderId);
            if (cur == null || cur.channelDeductStatus() != ChannelDeductStatus.PENDING) {
                return false;
            }
            StandaloneTransactionAdapter.put(ordersById, orderId, cur.withChannelDeductStatus(ChannelDeductStatus.SUCCEEDED, updatedAt));
            return true;
        });
    }

    @Override
    public boolean forceMarkChannelDeductPending(long orderId, Instant updatedAt) {
        return locked(() -> {
            SeckillOrder cur = ordersById.get(orderId);
            if (cur == null || cur.status() != OrderStatus.PAID || cur.channelDeductStatus() != ChannelDeductStatus.NONE) {
                return false;
            }
            StandaloneTransactionAdapter.put(ordersById, orderId, cur.withChannelDeductStatus(ChannelDeductStatus.PENDING, updatedAt));
            return true;
        });
    }

    @Override
    public boolean markRedisSynced(long orderId, Instant updatedAt) {
        return locked(() -> {
            SeckillOrder cur = ordersById.get(orderId);
            if (cur == null) {
                return false;
            }
            StandaloneTransactionAdapter.put(ordersById, orderId, cur.withRedisSynced(true, updatedAt));
            return true;
        });
    }

    @Override
    public boolean updateRefundStatus(long orderId, RefundStatus refundStatus, Instant updatedAt) {
        return locked(() -> {
            SeckillOrder cur = ordersById.get(orderId);
            if (cur == null) {
                return false;
            }
            StandaloneTransactionAdapter.put(ordersById, orderId, cur.withRefundStatus(refundStatus, updatedAt));
            return true;
        });
    }

    @Override
    public boolean touchUpdatedAt(long orderId, Instant updatedAt) {
        return locked(() -> {
            SeckillOrder cur = ordersById.get(orderId);
            if (cur == null) {
                return false;
            }
            StandaloneTransactionAdapter.put(ordersById, orderId, cur.withUpdatedAt(updatedAt));
            return true;
        });
    }

    @Override
    public List<SeckillOrder> findExpiredPendingOrders(Instant cutoff, Instant afterExpiry, long afterOrderId, int limit) {
        return locked(() -> ordersById.values().stream()
                .filter(o -> o.status() == OrderStatus.PENDING_PAYMENT && !o.payExpireTime().isAfter(cutoff))
                .filter(o -> afterExpiry == null || o.payExpireTime().isAfter(afterExpiry)
                        || (o.payExpireTime().equals(afterExpiry) && o.orderId() > afterOrderId))
                .sorted(Comparator.comparing(SeckillOrder::payExpireTime).thenComparingLong(SeckillOrder::orderId))
                .limit(limit)
                .toList());
    }

    @Override
    public long countExpiredPendingOrders(Instant cutoff) {
        return locked(() -> ordersById.values().stream()
                .filter(o -> o.status() == OrderStatus.PENDING_PAYMENT && !o.payExpireTime().isAfter(cutoff))
                .count());
    }

    @Override
    public List<SeckillOrder> findPendingPaymentCreateForCompensate(Instant updatedBefore, int limit) {
        return findPendingPaymentCreateForCompensate(updatedBefore, null, 0L, limit);
    }

    @Override
    public List<SeckillOrder> findPendingPaymentCreateForCompensate(
            Instant updatedBefore, Instant afterUpdatedAt, long afterOrderId, int limit) {
        return locked(() -> ordersById.values().stream()
                .filter(o -> o.paymentSyncState() == PaymentSyncState.PENDING && !o.updatedAt().isAfter(updatedBefore))
                .filter(o -> afterUpdatedAt == null || o.updatedAt().isAfter(afterUpdatedAt)
                        || (o.updatedAt().equals(afterUpdatedAt) && o.orderId() > afterOrderId))
                .sorted(Comparator.comparing(SeckillOrder::updatedAt).thenComparingLong(SeckillOrder::orderId))
                .limit(limit)
                .toList());
    }

    @Override
    public long countPendingPaymentCreateForCompensate(Instant updatedBefore) {
        return locked(() -> ordersById.values().stream()
                .filter(o -> o.paymentSyncState() == PaymentSyncState.PENDING && !o.updatedAt().isAfter(updatedBefore))
                .count());
    }

    @Override
    public List<SeckillOrder> findPendingChannelDeductForCompensate(Instant updatedBefore, int limit) {
        return findPendingChannelDeductForCompensate(updatedBefore, null, 0L, limit);
    }

    @Override
    public List<SeckillOrder> findPendingChannelDeductForCompensate(
            Instant updatedBefore, Instant afterUpdatedAt, long afterOrderId, int limit) {
        return locked(() -> ordersById.values().stream()
                .filter(o -> o.channelDeductStatus() == ChannelDeductStatus.PENDING && !o.updatedAt().isAfter(updatedBefore))
                .filter(o -> afterUpdatedAt == null || o.updatedAt().isAfter(afterUpdatedAt)
                        || (o.updatedAt().equals(afterUpdatedAt) && o.orderId() > afterOrderId))
                .sorted(Comparator.comparing(SeckillOrder::updatedAt).thenComparingLong(SeckillOrder::orderId))
                .limit(limit)
                .toList());
    }

    @Override
    public long countPendingChannelDeductForCompensate(Instant updatedBefore) {
        return locked(() -> ordersById.values().stream()
                .filter(o -> o.channelDeductStatus() == ChannelDeductStatus.PENDING && !o.updatedAt().isAfter(updatedBefore))
                .count());
    }

    @Override
    public List<SeckillOrder> findUnsyncedCanceledForCompensate(Instant updatedBefore, int limit) {
        return findUnsyncedCanceledForCompensate(updatedBefore, null, 0L, limit);
    }

    @Override
    public List<SeckillOrder> findUnsyncedCanceledForCompensate(
            Instant updatedBefore, Instant afterUpdatedAt, long afterOrderId, int limit) {
        return locked(() -> ordersById.values().stream()
                .filter(o -> o.status() == OrderStatus.CANCELED && !o.redisSynced() && !o.updatedAt().isAfter(updatedBefore))
                .filter(o -> afterUpdatedAt == null || o.updatedAt().isAfter(afterUpdatedAt)
                        || (o.updatedAt().equals(afterUpdatedAt) && o.orderId() > afterOrderId))
                .sorted(Comparator.comparing(SeckillOrder::updatedAt).thenComparingLong(SeckillOrder::orderId))
                .limit(limit)
                .toList());
    }

    @Override
    public long countUnsyncedCanceledForCompensate(Instant updatedBefore) {
        return locked(() -> ordersById.values().stream()
                .filter(o -> o.status() == OrderStatus.CANCELED && !o.redisSynced() && !o.updatedAt().isAfter(updatedBefore))
                .count());
    }

    @Override
    public List<SeckillOrder> findCanceledWithPaymentBetween(Instant from, Instant to, int limit) {
        return findCanceledWithPaymentBetween(from, to, null, 0L, limit);
    }

    @Override
    public List<SeckillOrder> findCanceledWithPaymentBetween(
            Instant from, Instant to, Instant afterCanceledAt, long afterOrderId, int limit) {
        return locked(() -> ordersById.values().stream()
                .filter(o -> o.status() == OrderStatus.CANCELED && o.paymentId() != null
                        && o.canceledAt() != null && !o.canceledAt().isBefore(from) && !o.canceledAt().isAfter(to))
                .filter(o -> afterCanceledAt == null || o.canceledAt().isAfter(afterCanceledAt)
                        || (o.canceledAt().equals(afterCanceledAt) && o.orderId() > afterOrderId))
                .sorted(Comparator.comparing(SeckillOrder::canceledAt).thenComparingLong(SeckillOrder::orderId))
                .limit(limit)
                .toList());
    }

    @Override
    public List<SeckillOrder> findPaidWithNoneChannelDeduct(int limit) {
        return findPaidWithNoneChannelDeduct(0L, limit);
    }

    @Override
    public List<SeckillOrder> findPaidWithNoneChannelDeduct(long afterOrderId, int limit) {
        return locked(() -> ordersById.values().stream()
                .filter(o -> o.status() == OrderStatus.PAID && o.channelDeductStatus() == ChannelDeductStatus.NONE
                        && o.orderId() > afterOrderId)
                .sorted(Comparator.comparingLong(SeckillOrder::orderId))
                .limit(limit)
                .toList());
    }

    @Override
    public List<SeckillOrder> findPaidBetween(Long campaignId, Instant start, Instant end) {
        return locked(() -> ordersById.values().stream()
                .filter(o -> o.status() == OrderStatus.PAID && (campaignId == null || o.campaignId() == campaignId))
                .filter(o -> o.paidAt() != null && !o.paidAt().isBefore(start) && !o.paidAt().isAfter(end))
                .sorted(Comparator.comparing(SeckillOrder::paidAt).thenComparingLong(SeckillOrder::orderId))
                .toList());
    }

    @Override
    public List<SeckillOrder> findPaidBetween(
            Long campaignId, Instant start, Instant end, Instant afterPaidAt, long afterOrderId, int limit) {
        return locked(() -> ordersById.values().stream()
                .filter(o -> o.status() == OrderStatus.PAID && (campaignId == null || o.campaignId() == campaignId))
                .filter(o -> o.paidAt() != null && !o.paidAt().isBefore(start) && !o.paidAt().isAfter(end))
                .filter(o -> afterPaidAt == null || o.paidAt().isAfter(afterPaidAt)
                        || (o.paidAt().equals(afterPaidAt) && o.orderId() > afterOrderId))
                .sorted(Comparator.comparing(SeckillOrder::paidAt).thenComparingLong(SeckillOrder::orderId))
                .limit(limit)
                .toList());
    }

    @Override
    public List<SeckillOrder> findByCampaignId(long campaignId) {
        return locked(() -> ordersById.values().stream().filter(o -> o.campaignId() == campaignId).toList());
    }

    @Override
    public List<SeckillOrder> findByCampaignAndSku(long campaignId, String skuId) {
        return locked(() -> ordersById.values().stream()
                .filter(o -> o.campaignId() == campaignId && skuId.equals(o.skuId()))
                .toList());
    }

    @Override
    public long countByCampaignSkuAndStatus(long campaignId, String skuId, OrderStatus status) {
        return locked(() -> ordersById.values().stream()
                .filter(o -> o.campaignId() == campaignId && skuId.equals(o.skuId()) && o.status() == status)
                .count());
    }

    @Override
    public long countByCampaignSkuAndChannelDeductStatus(long campaignId, String skuId, ChannelDeductStatus status) {
        return locked(() -> ordersById.values().stream()
                .filter(o -> o.campaignId() == campaignId && skuId.equals(o.skuId()) && o.channelDeductStatus() == status)
                .count());
    }

    // ==================== UserRateLimitPort (Lua-1 semantics) ====================

    @Override
    public CheckResult checkRateLimitAndDedup(BusinessKey key, long candidateTicketId, boolean holdFlag, Instant now) {
        ensureRedisAvailable();
        Object lock = userLocks.computeIfAbsent(key.userId(), u -> new Object());
        synchronized (lock) {
            // T115: single authoritative clock for the sliding window, tolerating skewed/reordered caller clocks.
            Instant authoritativeNow = clock.instant();
            long nowMs = authoritativeNow.toEpochMilli();
            Deque<Long> window = rateLimitWindows.computeIfAbsent(key.userId(), u -> new ArrayDeque<>());
            window.removeIf(ts -> ts <= nowMs - RATE_LIMIT_WINDOW_MS);
            if (window.size() >= RATE_LIMIT_MAX) {
                return new CheckResult(Outcome.RATE_LIMITED, "");
            }
            window.addLast(nowMs);

            String bkKey = key.redisBusinessKey();
            TimedValue existing = businessKeys.get(bkKey);
            if (existing != null && !existing.isExpired(authoritativeNow)) {
                return new CheckResult(Outcome.DUPLICATE, existing.value());
            }
            if (holdFlag) {
                businessKeys.put(bkKey, new TimedValue("INFLIGHT:" + candidateTicketId, authoritativeNow.plus(INFLIGHT_HOLD_TTL)));
                return new CheckResult(Outcome.ACQUIRED, "");
            }
            return new CheckResult(Outcome.PASSED_NO_HOLD, "");
        }
    }

    @Override
    public CheckResult acquireInFlightHold(BusinessKey key, long candidateTicketId, Instant now) {
        ensureRedisAvailable();
        Object lock = userLocks.computeIfAbsent(key.userId(), u -> new Object());
        synchronized (lock) {
            Instant authoritativeNow = clock.instant();
            String bkKey = key.redisBusinessKey();
            TimedValue existing = businessKeys.get(bkKey);
            if (existing != null && !existing.isExpired(authoritativeNow)) {
                return new CheckResult(Outcome.DUPLICATE, existing.value());
            }
            businessKeys.put(bkKey, new TimedValue("INFLIGHT:" + candidateTicketId, authoritativeNow.plus(INFLIGHT_HOLD_TTL)));
            return new CheckResult(Outcome.ACQUIRED, "");
        }
    }

    @Override
    public boolean commitQueuedHold(BusinessKey key, long ticketId) {
        ensureRedisAvailable();
        synchronized (userLocks.computeIfAbsent(key.userId(), u -> new Object())) {
            Instant authoritativeNow = clock.instant();
            String bkKey = key.redisBusinessKey();
            TimedValue cur = businessKeys.get(bkKey);
            if (cur == null || cur.isExpired(authoritativeNow)) {
                return false;
            }
            String[] parts = cur.value().split(":", 3);
            if (parts.length < 2 || !Long.toString(ticketId).equals(parts[1])) {
                return false;
            }
            if (!"INFLIGHT".equals(parts[0])) {
                return true;
            }
            businessKeys.put(bkKey, new TimedValue("QUEUED:" + ticketId, authoritativeNow.plus(QUEUED_HOLD_TTL)));
            return true;
        }
    }

    @Override
    public void releaseQueuedHold(BusinessKey key, long ticketId) {
        ensureRedisAvailable();
        Object lock = userLocks.computeIfAbsent(key.userId(), u -> new Object());
        synchronized (lock) {
            String bkKey = key.redisBusinessKey();
            TimedValue cur = businessKeys.get(bkKey);
            if (cur != null && (("QUEUED:" + ticketId).equals(cur.value()) || ("INFLIGHT:" + ticketId).equals(cur.value()))) {
                businessKeys.remove(bkKey);
            }
        }
    }

    @Override
    public void rebindQueuedHold(BusinessKey key, long duplicateTicketId, long originalTicketId) {
        ensureRedisAvailable();
        synchronized (userLocks.computeIfAbsent(key.userId(), u -> new Object())) {
            TimedValue current = businessKeys.get(key.redisBusinessKey());
            if (current != null && (current.value().equals("QUEUED:" + duplicateTicketId)
                    || current.value().equals("INFLIGHT:" + duplicateTicketId))) {
                businessKeys.put(key.redisBusinessKey(), new TimedValue("QUEUED:" + originalTicketId,
                        clock.instant().plus(QUEUED_HOLD_TTL)));
            }
        }
    }

    @Override
    public void markPendingPayment(BusinessKey key, long ticketId, long orderId, String paymentId) {
        ensureRedisAvailable();
        String val = "PENDING_PAYMENT:" + ticketId + ":" + orderId + ":" + (paymentId == null ? "" : paymentId);
        updateBusinessKey(key, ticketId, false, true, new TimedValue(val, clock.instant().plus(MIN_PENDING_PAYMENT_TTL)));
    }

    @Override
    public void markPendingPayment(BusinessKey key, long ticketId, long orderId, String paymentId,
                                   Instant payExpireTime, Instant now) {
        ensureRedisAvailable();
        Instant baseNow = now != null ? now : clock.instant();
        Duration ttl = MIN_PENDING_PAYMENT_TTL;
        if (payExpireTime != null) {
            Duration untilGrace = Duration.between(baseNow, payExpireTime.plus(PENDING_PAYMENT_GRACE));
            if (untilGrace.compareTo(ttl) > 0) {
                ttl = untilGrace;
            }
        }
        String val = "PENDING_PAYMENT:" + ticketId + ":" + orderId + ":" + (paymentId == null ? "" : paymentId);
        updateBusinessKey(key, ticketId, false, true, new TimedValue(val, baseNow.plus(ttl)));
    }

    @Override
    public void markPaid(BusinessKey key, long ticketId, long orderId, String paymentId, Instant campaignEndTime, Instant now) {
        ensureRedisAvailable();
        // F9: max(7d, campaign.endTime - now + 24h)
        Duration minSevenDays = Duration.ofDays(7);
        Duration untilPostEnd = Duration.between(now, campaignEndTime.plus(Duration.ofHours(24)));
        Duration ttl = untilPostEnd.compareTo(minSevenDays) > 0 ? untilPostEnd : minSevenDays;
        String val = "PAID:" + ticketId + ":" + orderId + ":" + (paymentId == null ? "" : paymentId);
        updateBusinessKey(key, ticketId, true, true, new TimedValue(val, now.plus(ttl)));
    }

    @Override
    public void deleteBusinessKey(BusinessKey key, long ticketId) {
        ensureRedisAvailable();
        updateBusinessKey(key, ticketId, false, false, null);
    }

    private void updateBusinessKey(BusinessKey key, long ticketId, boolean paid, boolean createIfAbsent, TimedValue replacement) {
        synchronized (userLocks.computeIfAbsent(key.userId(), u -> new Object())) {
            String redisKey = key.redisBusinessKey();
            TimedValue current = businessKeys.get(redisKey);
            if (current == null || current.isExpired(clock.instant())) {
                if (createIfAbsent && replacement != null) {
                    businessKeys.put(redisKey, replacement);
                }
                return;
            }
            String[] parts = current.value().split(":", 3);
            if (parts.length < 2 || !Long.toString(ticketId).equals(parts[1]) || ("PAID".equals(parts[0]) && !paid)) {
                return;
            }
            if (replacement == null) {
                businessKeys.remove(redisKey);
            } else {
                businessKeys.put(redisKey, replacement);
            }
        }
    }

    @Override
    public Optional<String> findBusinessKeyValue(BusinessKey key) {
        TimedValue tv = businessKeys.get(key.redisBusinessKey());
        if (tv == null || tv.isExpired(clock.instant())) {
            return Optional.empty();
        }
        return Optional.of(tv.value());
    }

    // ==================== QuotaReservationPort (Lua-2..5 semantics) ====================

    @Override
    public ReserveResult reserveStock(long campaignId, String skuId, long ticketId, String userId, Instant now) {
        ensureRedisAvailable();
        String sk = skuKey(campaignId, skuId);
        Object lock = skuLocks.computeIfAbsent(sk, k -> new Object());
        synchronized (lock) {
            Integer cur = redisStocks.get(sk);
            if (cur == null || cur < 1) {
                return new ReserveResult(false, cur == null ? -1 : cur);
            }
            int next = cur - 1;
            redisStocks.put(sk, next);
            reservations.computeIfAbsent(sk, k -> new ConcurrentHashMap<>())
                    .put(ticketId, new StaleReservation(campaignId, skuId, ticketId, userId, now));
            return new ReserveResult(true, next);
        }
    }

    @Override
    public long rollbackReservation(long campaignId, String skuId, long ticketId) {
        ensureRedisAvailable();
        String sk = skuKey(campaignId, skuId);
        Object lock = skuLocks.computeIfAbsent(sk, k -> new Object());
        synchronized (lock) {
            Map<Long, StaleReservation> map = reservations.get(sk);
            if (map == null || map.remove(ticketId) == null) {
                return -1L;
            }
            Integer cur = redisStocks.get(sk);
            if (cur == null) {
                return 0L;
            }
            int next = cur + 1;
            redisStocks.put(sk, next);
            return next;
        }
    }

    @Override
    public RestoreResult restoreCanceledStock(long campaignId, String skuId, long orderId, int totalStock) {
        ensureRedisAvailable();
        String sk = skuKey(campaignId, skuId);
        Object lock = skuLocks.computeIfAbsent(sk, k -> new Object());
        synchronized (lock) {
            Set<Long> set = restoredOrderIds.computeIfAbsent(sk, k -> ConcurrentHashMap.newKeySet());
            if (!set.add(orderId)) {
                Integer cur = redisStocks.get(sk);
                return new RestoreResult(false, cur == null ? -1 : cur);
            }
            Integer cur = redisStocks.get(sk);
            if (cur == null) {
                return new RestoreResult(true, -1);
            }
            int next = Math.min(totalStock, cur + 1);
            redisStocks.put(sk, next);
            return new RestoreResult(true, next);
        }
    }

    @Override
    public void warmupStock(long campaignId, String skuId, int totalStock, Duration ttl) {
        ensureRedisAvailable();
        String sk = skuKey(campaignId, skuId);
        Object lock = skuLocks.computeIfAbsent(sk, k -> new Object());
        synchronized (lock) {
            redisStocks.putIfAbsent(sk, totalStock);
        }
    }

    @Override
    public boolean reconcileStock(long campaignId, String skuId, int observedStock, int observedInFlight, int mysqlRemaining) {
        ensureRedisAvailable();
        String sk = skuKey(campaignId, skuId);
        synchronized (skuLocks.computeIfAbsent(sk, ignored -> new Object())) {
            int target = Math.max(0, mysqlRemaining - observedInFlight);
            if (!Objects.equals(redisStocks.get(sk), observedStock)
                    || countInFlightReservations(campaignId, skuId) != observedInFlight
                    || target == observedStock || (target > observedStock && observedInFlight != 0)) {
                return false;
            }
            redisStocks.put(sk, target);
            return true;
        }
    }

    @Override
    public OptionalInt getCurrentStock(long campaignId, String skuId) {
        Integer cur = redisStocks.get(skuKey(campaignId, skuId));
        return cur == null ? OptionalInt.empty() : OptionalInt.of(cur);
    }

    @Override
    public void removeReservation(long campaignId, String skuId, long ticketId) {
        Map<Long, StaleReservation> map = reservations.get(skuKey(campaignId, skuId));
        if (map != null) {
            map.remove(ticketId);
        }
    }

    @Override
    public List<StaleReservation> findStaleReservations(Instant olderThan) {
        List<StaleReservation> stale = new ArrayList<>();
        for (Map<Long, StaleReservation> map : reservations.values()) {
            for (StaleReservation r : map.values()) {
                if (!r.reservedAt().isAfter(olderThan)) {
                    stale.add(r);
                }
            }
        }
        return stale;
    }

    @Override
    public int countInFlightReservations(long campaignId, String skuId) {
        Map<Long, StaleReservation> map = reservations.get(skuKey(campaignId, skuId));
        return map == null ? 0 : map.size();
    }

    @Override
    public List<Long> findReservationTicketIds(long campaignId, String skuId) {
        ensureRedisAvailable();
        Map<Long, StaleReservation> map = reservations.get(skuKey(campaignId, skuId));
        return map == null ? List.of() : List.copyOf(map.keySet());
    }

    // ==================== TicketCachePort ====================

    @Override
    public void putQueued(PurchaseTicketView ticket, Duration ttl) {
        ensureRedisAvailable();
        writeTicketMonotonic(ticket, ttl);
    }

    @Override
    public void putTerminal(PurchaseTicketView ticket, Duration ttl) {
        ensureRedisAvailable();
        writeTicketMonotonic(ticket, ttl);
    }

    private void writeTicketMonotonic(PurchaseTicketView ticket, Duration ttl) {
        long tid = Long.parseLong(ticket.ticketId());
        Instant now = clock.instant();
        winningTickets.compute(tid, (k, existing) -> {
            if (existing != null && !existing.isExpired(now)) {
                PurchaseTicketView cur = existing.view();
                if (ticket.status() == com.xfwang1993.seckill.domain.purchase.TicketStatus.QUEUED) {
                    return existing;
                }
                if (cur.status() == com.xfwang1993.seckill.domain.purchase.TicketStatus.SUCCEEDED
                        && ticket.status() != com.xfwang1993.seckill.domain.purchase.TicketStatus.SUCCEEDED) {
                    return existing;
                }
                if (cur.status() == com.xfwang1993.seckill.domain.purchase.TicketStatus.FAILED
                        && ticket.status() != com.xfwang1993.seckill.domain.purchase.TicketStatus.FAILED) {
                    return existing;
                }
                if ((cur.orderStatus() == OrderStatus.PAID || cur.orderStatus() == OrderStatus.CANCELED)
                        && ticket.orderStatus() != cur.orderStatus()) {
                    return existing;
                }
                if (ticket.orderStatus() == OrderStatus.PENDING_PAYMENT
                        && (ticket.paymentId() == null || ticket.paymentId().isBlank())
                        && cur.paymentId() != null && !cur.paymentId().isBlank()) {
                    return existing;
                }
            }
            return new TimedTicket(ticket, now.plus(ttl));
        });
    }

    @Override
    public Optional<PurchaseTicketView> find(long ticketId) {
        ensureRedisAvailable();
        TimedTicket tt = winningTickets.get(ticketId);
        if (tt == null || tt.isExpired(clock.instant())) {
            return Optional.empty();
        }
        return Optional.of(tt.view());
    }

    @Override
    public void delete(long ticketId) {
        winningTickets.remove(ticketId);
    }

    // ==================== PurchaseQueuePort & OrderAsyncEventPort ====================

    @Override
    public void publishOrderCreateSync(OrderCreateMessage message) {
        if (mqUnavailable.get()) {
            throw new PurchaseQueuePort.PublishException(false, "RocketMQ broker unavailable (simulated)");
        }
        Consumer<OrderCreateMessage> handler = this.orderCreateHandler;
        if (handler != null) {
            handler.accept(message);
        }
    }

    public void clearHotRedisForTest() {
        businessKeys.clear();
        redisStocks.clear();
        reservations.clear();
        winningTickets.clear();
    }

    public void removeBusinessKeyForTest(BusinessKey key) {
        businessKeys.remove(key.redisBusinessKey());
    }

    public void clearTicketCacheForTest() {
        winningTickets.clear();
    }

    @Override
    public void publishPaymentCreate(long orderId, Duration delay) {
        if (mqUnavailable.get()) {
            throw new IllegalStateException("RocketMQ broker unavailable (simulated)");
        }
        Consumer<Long> handler = this.paymentCreateHandler;
        if (handler != null && (delay == null || delay.isZero())) {
            handler.accept(orderId);
        }
    }

    @Override
    public void publishChannelDeduct(long orderId, long campaignId, String skuId, Instant paidAt, Duration delay) {
        if (mqUnavailable.get()) {
            throw new IllegalStateException("RocketMQ broker unavailable (simulated)");
        }
        Consumer<Long> handler = this.channelDeductHandler;
        if (handler != null && (delay == null || delay.isZero())) {
            handler.accept(orderId);
        }
    }

    @Override
    public void publishRedisSync(long orderId, long campaignId, String skuId, Duration delay) {
        if (mqUnavailable.get()) {
            throw new IllegalStateException("RocketMQ broker unavailable (simulated)");
        }
        Consumer<Long> handler = this.redisSyncHandler;
        if (handler != null && (delay == null || delay.isZero())) {
            handler.accept(orderId);
        }
    }

    @Override
    public void publishAuditEvent(AuditEvent event) {
        auditEventRepository.saveIgnore(event);
    }

    private void ensureRedisAvailable() {
        if (redisUnavailable.get()) {
            throw new IllegalStateException("Redis unavailable (simulated)");
        }
    }

    private static String skuKey(long campaignId, String skuId) {
        return campaignId + ":" + BusinessKey.encodeComponent(skuId);
    }

    private static String activeBizKey(String userId, long campaignId, String skuId) {
        return BusinessKey.encodeComponent(userId) + "|" + campaignId + "|" + BusinessKey.encodeComponent(skuId);
    }
}
