package com.xfwang1993.seckill.domain.reconciliation;

/**
 * Standardized anomaly classification across internal, payment, and external inventory domains (data-model.md §2.5).
 */
public enum DiffType {
    INTERNAL_STOCK_DRIFT,
    LOCAL_FAULT_UNDERSELL,
    P1_MISSING_PAID_NOTIFY,
    P2_CANCELED_PAID_NO_REFUND,
    P3_PAID_LOCAL_UNPAID_REMOTE,
    P4_DUPLICATE_PAYMENT,
    P5_REFUND_STUCK_OR_FAILED,
    P6_PAYMENT_CREATE_AMBIGUOUS,
    P7_AMOUNT_AUDIT_DIFF,
    I1_MISSING_EXTERNAL_DEDUCT,
    I2_EXTERNAL_OVER_OR_DUP_DEDUCT
}
