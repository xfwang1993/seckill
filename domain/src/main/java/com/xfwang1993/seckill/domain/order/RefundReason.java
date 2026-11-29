package com.xfwang1993.seckill.domain.order;

/**
 * Reason for initiating an idempotent refund record (FR-10.3, BR-15 ③).
 */
public enum RefundReason {
    LATE_PAYMENT_AFTER_CANCEL,
    DUPLICATE_PAYMENT,
    RECONCILE_COMPENSATION
}
