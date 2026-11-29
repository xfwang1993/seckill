package com.xfwang1993.seckill.infrastructure.standalone;

import com.xfwang1993.seckill.domain.audit.AuditEvent;
import com.xfwang1993.seckill.domain.audit.AuditEventRepository;
import com.xfwang1993.seckill.domain.audit.AuditEventType;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

import static com.xfwang1993.seckill.infrastructure.standalone.StandaloneTransactionAdapter.locked;

/**
 * Thread-safe standalone {@link AuditEventRepository} using deduplicated {@code INSERT IGNORE} semantics.
 */
public final class StandaloneAuditEventRepository implements AuditEventRepository {

    private final Map<String, AuditEvent> byDedup = new ConcurrentHashMap<>();

    @Override
    public boolean saveIgnore(AuditEvent event) {
        return locked(() -> {
            String key = event.orderId() + "|" + event.eventType().name() + "|" + event.bizRefId();
            return StandaloneTransactionAdapter.insert(byDedup, key, event);
        });
    }

    @Override
    public void saveBatchIgnore(List<AuditEvent> events) {
        locked(() -> {
            for (AuditEvent event : events) {
                saveIgnore(event);
            }
        });
    }

    @Override
    public Optional<AuditEvent> findByBizRefAndType(String bizRefId, AuditEventType eventType) {
        return locked(() -> byDedup.values().stream()
                .filter(e -> bizRefId.equals(e.bizRefId()) && e.eventType() == eventType)
                .findFirst());
    }

    @Override
    public List<AuditEvent> findByCampaignAndSku(long campaignId, String skuId) {
        return locked(() -> byDedup.values().stream()
                .filter(e -> e.campaignId() == campaignId && skuId.equals(e.skuId()))
                .toList());
    }

    @Override
    public boolean existsByOrderAndType(long orderId, AuditEventType eventType) {
        return locked(() -> byDedup.values().stream()
                .anyMatch(e -> e.orderId() == orderId && e.eventType() == eventType));
    }
}
