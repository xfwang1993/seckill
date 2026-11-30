package com.xfwang1993.seckill.domain.order;

/**
 * Authoritative order lifecycle states (spec.md §6.3).
 */
public enum OrderStatus {
    PENDING_PAYMENT,
    PAID,
    CANCELED
}
