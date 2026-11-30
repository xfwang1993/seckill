package com.xfwang1993.seckill.domain.audit;

import java.util.List;
import java.util.Optional;

/**
 * Persistence contract for {@link AuditEvent} supporting idempotent batch {@code INSERT IGNORE}
 * and fallback lookups for {@link AuditEventType#POST_QUEUE_FAILED} winning tickets.
 */
public interface AuditEventRepository {

    /** Returns true only on the first insert for this business event. */
    boolean saveIgnore(AuditEvent event);

    void saveBatchIgnore(List<AuditEvent> events);

    Optional<AuditEvent> findByBizRefAndType(String bizRefId, AuditEventType eventType);

    List<AuditEvent> findByCampaignAndSku(long campaignId, String skuId);

    boolean existsByOrderAndType(long orderId, AuditEventType eventType);
}
