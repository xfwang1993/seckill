package com.xfwang1993.seckill.domain.reconciliation;

/**
 * Resolution lifecycle of a {@link ReconciliationDiff}.
 */
public enum ResolutionStatus {
    OPEN,
    AUTO_HEALED,
    MANUAL_RESOLVED,
    IGNORED
}
