package com.xfwang1993.seckill.domain.reconciliation;

import java.util.List;

/**
 * Persistence contract for {@link ReconciliationDiff} with deduplication on
 * {@code (domain, diffType, orderId, paymentId)}.
 */
public interface ReconciliationRepository {

    /**
     * Inserts the diff if no identical dedup tuple exists.
     *
     * @return true if inserted newly (used to avoid repeated alert flooding), false if deduplicated
     */
    boolean saveIfAbsent(ReconciliationDiff diff);

    List<ReconciliationDiff> findByDomain(ReconciliationDomain domain);

    List<ReconciliationDiff> findOpenDiffs();

    List<ReconciliationDiff> findAll();
}
