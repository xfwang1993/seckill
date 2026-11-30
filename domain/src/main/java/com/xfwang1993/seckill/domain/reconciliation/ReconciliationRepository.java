package com.xfwang1993.seckill.domain.reconciliation;

import java.time.Instant;
import java.util.List;

/**
 * Persistence contract for {@link ReconciliationDiff} with deduplication on
 * {@code (domain, diffType, orderId, paymentId, scopeCampaign, scopeSku)} and lifecycle transitions
 * ({@code OPEN -> AUTO_HEALED}, severity escalation {@code P1 -> P0}) (T079, T108).
 */
public interface ReconciliationRepository {

    enum UpsertResult {
        INSERTED,
        ESCALATED,
        RESOLVED,
        UNCHANGED
    }

    /**
     * Inserts the diff if no identical dedup tuple exists.
     *
     * @return true if inserted newly (used to avoid repeated alert flooding), false if deduplicated
     */
    boolean saveIfAbsent(ReconciliationDiff diff);

    /**
     * Inserts a new diff or updates an existing diff's lifecycle/severity cleanly:
     * transitions {@code OPEN -> AUTO_HEALED} on confirmed resolution and escalates lower severity
     * (e.g. {@code P1 -> P0}) without losing repeatable audit history (T108).
     */
    default UpsertResult upsertDiff(ReconciliationDiff diff, Instant now) {
        return saveIfAbsent(diff) ? UpsertResult.INSERTED : UpsertResult.UNCHANGED;
    }

    /**
     * Transitions an existing {@code OPEN} diff matching the dedup tuple to {@code AUTO_HEALED}.
     */
    default boolean markResolved(
            ReconciliationDomain domain,
            DiffType diffType,
            long orderId,
            String paymentId,
            Long campaignId,
            String skuId,
            String actualDetail,
            Instant resolvedAt) {
        return false;
    }

    List<ReconciliationDiff> findByDomain(ReconciliationDomain domain);

    List<ReconciliationDiff> findOpenDiffs();

    List<ReconciliationDiff> findAll();
}
