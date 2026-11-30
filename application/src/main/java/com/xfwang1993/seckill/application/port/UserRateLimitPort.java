package com.xfwang1993.seckill.application.port;

import com.xfwang1993.seckill.domain.shared.BusinessKey;

import java.time.Instant;
import java.util.Optional;

/**
 * Outbound port combining per-user global 5 req/s sliding-window rate limiting and
 * {@code seckill:bk:{userId}:{campaignId}:{skuId}} deduplication in 1 atomic Redis Lua RTT (data-model.md §4, F1, F9).
 */
public interface UserRateLimitPort {

    enum Outcome {
        RATE_LIMITED,
        DUPLICATE,
        ACQUIRED,
        PASSED_NO_HOLD
    }

    record CheckResult(Outcome outcome, String existingBusinessKeyValue) {
    }

    /**
     * Atomically evaluates 5/s sliding window and business-key dedup.
     * When {@code holdFlag} is false, never writes {@code seckill:bk} and returns {@link Outcome#PASSED_NO_HOLD} (F1).
     * When {@code holdFlag} is true, writes a short-lived {@code INFLIGHT:{candidateTicketId}} hold until committed.
     */
    CheckResult checkRateLimitAndDedup(BusinessKey key, long candidateTicketId, boolean holdFlag, Instant now);

    /**
     * Acquires a provisional {@code INFLIGHT:{candidateTicketId}} hold without consuming an additional rate-limit slot
     * (used on cold-cache miss after rate limit already passed with {@code holdFlag=false}).
     */
    default CheckResult acquireInFlightHold(BusinessKey key, long candidateTicketId, Instant now) {
        return checkRateLimitAndDedup(key, candidateTicketId, true, now);
    }

    /**
     * Atomically promotes {@code INFLIGHT:{ticketId}} to {@code QUEUED:{ticketId}} (180s TTL) after stock reservation
     * and broker-confirmed enqueue succeed. Returns true if promoted or already advanced past {@code INFLIGHT}.
     */
    default boolean commitQueuedHold(BusinessKey key, long ticketId) {
        return true;
    }

    /**
     * CAS-deletes {@code seckill:bk} only if its current value equals {@code INFLIGHT:{ticketId}} or {@code QUEUED:{ticketId}}.
     */
    void releaseQueuedHold(BusinessKey key, long ticketId);

    /** When a new ticket hits the DB uniqueness fence, point its queued hold back at the original ticket. */
    void rebindQueuedHold(BusinessKey key, long duplicateTicketId, long originalTicketId);

    void markPendingPayment(BusinessKey key, long ticketId, long orderId, String paymentId);

    /**
     * Marks business key {@code PENDING_PAYMENT} with TTL covering at least {@code payExpireTime + 30m} (min 60m),
     * recreating the key if it expired or Redis restarted.
     */
    default void markPendingPayment(BusinessKey key, long ticketId, long orderId, String paymentId,
                                    Instant payExpireTime, Instant now) {
        markPendingPayment(key, ticketId, orderId, paymentId);
    }

    /**
     * Marks business key PAID with TTL {@code max(7d, campaignEndTime - now + 24h)} (F9).
     */
    void markPaid(BusinessKey key, long ticketId, long orderId, String paymentId, Instant campaignEndTime, Instant now);

    /** Removes the canceled ticket only, preserving a subsequent purchase of the same SKU. */
    void deleteBusinessKey(BusinessKey key, long ticketId);

    Optional<String> findBusinessKeyValue(BusinessKey key);
}
