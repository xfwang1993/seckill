package com.xfwang1993.seckill.domain.order;

/**
 * Auxiliary refund state attached to an order for user-facing display (FR-15.3, §6.3);
 * never restores stock or per-user purchase quota.
 */
public enum RefundStatus {
    NONE,
    REFUNDING,
    REFUNDED,
    REFUND_FAILED
}
