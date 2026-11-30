package com.xfwang1993.seckill.domain.audit;

import java.time.Instant;
import java.util.Objects;

/**
 * Immutable stock/order/refund audit trail entry aligned with {@code seckill_audit_event} (data-model.md §2.5).
 */
public record AuditEvent(
        long eventId,
        long campaignId,
        String skuId,
        long orderId,
        String userId,
        AuditEventType eventType,
        int stockDelta,
        String bizRefId,
        String detail,
        String source,
        Instant occurredAt
) {

    public AuditEvent {
        if (eventId <= 0) {
            throw new IllegalArgumentException("eventId must be positive");
        }
        if (campaignId <= 0) {
            throw new IllegalArgumentException("campaignId must be positive");
        }
        if (skuId == null || skuId.isBlank()) {
            throw new IllegalArgumentException("skuId must not be blank");
        }
        if (orderId < 0) {
            throw new IllegalArgumentException("orderId must be >= 0");
        }
        if (userId == null || userId.isBlank()) {
            throw new IllegalArgumentException("userId must not be blank");
        }
        Objects.requireNonNull(eventType, "eventType must not be null");
        if (bizRefId == null || bizRefId.isBlank()) {
            throw new IllegalArgumentException("bizRefId must not be blank");
        }
        if (source == null || source.isBlank()) {
            throw new IllegalArgumentException("source must not be blank");
        }
        Objects.requireNonNull(occurredAt, "occurredAt must not be null");
    }
}
