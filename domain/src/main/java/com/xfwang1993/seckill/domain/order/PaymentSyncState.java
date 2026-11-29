package com.xfwang1993.seckill.domain.order;

/**
 * Embedded async payment creation state on {@code seckill_order} (eliminates separate payment outbox table).
 */
public enum PaymentSyncState {
    PENDING,
    CREATED,
    ABANDONED
}
