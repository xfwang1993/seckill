package com.xfwang1993.seckill.domain.reconciliation;

import java.time.Instant;
import java.util.Objects;

/**
 * Reconciliation anomaly ledger entry aligned with {@code seckill_reconciliation_diff} (data-model.md §2.5).
 */
public record ReconciliationDiff(
        long diffId,
        String batchKey,
        ReconciliationDomain domain,
        DiffType diffType,
        DiffSeverity severity,
        Long campaignId,
        String skuId,
        long orderId,
        String paymentId,
        String expectedDetail,
        String actualDetail,
        ResolutionStatus resolutionStatus,
        Instant resolvedAt,
        Instant createdAt
) {

    public ReconciliationDiff {
        if (diffId <= 0) {
            throw new IllegalArgumentException("diffId must be positive");
        }
        if (batchKey == null || batchKey.isBlank()) {
            throw new IllegalArgumentException("batchKey must not be blank");
        }
        Objects.requireNonNull(domain, "domain must not be null");
        Objects.requireNonNull(diffType, "diffType must not be null");
        Objects.requireNonNull(severity, "severity must not be null");
        if (orderId < 0) {
            throw new IllegalArgumentException("orderId must be >= 0");
        }
        paymentId = paymentId == null ? "" : paymentId;
        Objects.requireNonNull(resolutionStatus, "resolutionStatus must not be null");
        Objects.requireNonNull(createdAt, "createdAt must not be null");
    }
}
