package com.xfwang1993.seckill.domain.order;

/**
 * Embedded async external channel inventory deduction state on {@code seckill_order} (FR-10.9, AC-27).
 */
public enum ChannelDeductStatus {
    NONE,
    PENDING,
    SUCCEEDED
}
