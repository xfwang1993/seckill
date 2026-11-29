package com.xfwang1993.seckill.domain.order;

/**
 * Explicit reason recorded when an order transitions to {@link OrderStatus#CANCELED}.
 */
public enum CancelReason {
    TIMEOUT,
    USER_CANCEL,
    PAYMENT_FAILED
}
