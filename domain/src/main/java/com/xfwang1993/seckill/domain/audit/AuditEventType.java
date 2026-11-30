package com.xfwang1993.seckill.domain.audit;

/**
 * Immutable audit event types persisted asynchronously via {@code seckill-audit-event} (data-model.md §2.5).
 */
public enum AuditEventType {
    STOCK_DEDUCT,
    ORDER_PAID,
    ORDER_CANCELED_TIMEOUT,
    ORDER_CANCELED_USER,
    ORDER_CANCELED_PAY_FAILED,
    STOCK_RESTORE,
    EXTERNAL_DEDUCT,
    REFUND_INITIATED,
    REFUND_FINALIZED,
    DUPLICATE_TICKET,
    LOCAL_FAULT_REJECTION,
    POST_QUEUE_FAILED,
    RECONCILE_CHECKPOINT
}
