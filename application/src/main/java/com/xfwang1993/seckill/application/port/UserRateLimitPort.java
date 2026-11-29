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
     */
    CheckResult checkRateLimitAndDedup(BusinessKey key, long candidateTicketId, boolean holdFlag, Instant now);

    /**
     * CAS-deletes {@code seckill:bk} only if its current value equals {@code QUEUED:{ticketId}}.
     */
    void releaseQueuedHold(BusinessKey key, long ticketId);

    /** When a new ticket hits the DB uniqueness fence, point its queued hold back at the original ticket. */
    void rebindQueuedHold(BusinessKey key, long duplicateTicketId, long originalTicketId);

    void markPendingPayment(BusinessKey key, long ticketId, long orderId, String paymentId);

    /**
     * Marks business key PAID with TTL {@code max(7d, campaignEndTime - now + 24h)} (F9).
     */
    void markPaid(BusinessKey key, long ticketId, long orderId, String paymentId, Instant campaignEndTime, Instant now);

    /** Removes the canceled ticket only, preserving a subsequent purchase of the same SKU. */
    void deleteBusinessKey(BusinessKey key, long ticketId);

    Optional<String> findBusinessKeyValue(BusinessKey key);
}
