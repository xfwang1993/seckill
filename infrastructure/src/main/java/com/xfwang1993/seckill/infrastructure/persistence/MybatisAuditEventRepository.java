package com.xfwang1993.seckill.infrastructure.persistence;

import com.xfwang1993.seckill.domain.audit.AuditEvent;
import com.xfwang1993.seckill.domain.audit.AuditEventRepository;
import com.xfwang1993.seckill.domain.audit.AuditEventType;
import com.xfwang1993.seckill.infrastructure.persistence.mapper.AuxiliaryTableMapper;
import com.xfwang1993.seckill.infrastructure.persistence.po.SeckillPos;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * MyBatis-Plus {@link AuditEventRepository} backed by {@code seckill_audit_event} using {@code INSERT IGNORE} (T033).
 */
public final class MybatisAuditEventRepository implements AuditEventRepository {

    private final AuxiliaryTableMapper mapper;

    public MybatisAuditEventRepository(AuxiliaryTableMapper mapper) {
        this.mapper = Objects.requireNonNull(mapper);
    }

    @Override
    public boolean saveIgnore(AuditEvent event) {
        return mapper.insertAuditIgnore(toPo(event)) == 1;
    }

    @Override
    public void saveBatchIgnore(List<AuditEvent> events) {
        if (!events.isEmpty()) {
            mapper.insertAuditBatchIgnore(events.stream().map(MybatisAuditEventRepository::toPo).toList());
        }
    }

    @Override
    public Optional<AuditEvent> findByBizRefAndType(String bizRefId, AuditEventType eventType) {
        SeckillPos.AuditEventPo po = mapper.selectAuditByBizRefAndType(bizRefId, eventType.name());
        return po == null ? Optional.empty() : Optional.of(toDomain(po));
    }

    @Override
    public List<AuditEvent> findByCampaignAndSku(long campaignId, String skuId) {
        return mapper.selectAuditsByCampaignAndSku(campaignId, skuId).stream().map(MybatisAuditEventRepository::toDomain).toList();
    }

    @Override
    public boolean existsByOrderAndType(long orderId, AuditEventType eventType) {
        return mapper.countAuditByOrderAndType(orderId, eventType.name()) > 0;
    }

    private static SeckillPos.AuditEventPo toPo(AuditEvent e) {
        SeckillPos.AuditEventPo po = new SeckillPos.AuditEventPo();
        po.eventId = e.eventId();
        po.campaignId = e.campaignId();
        po.skuId = e.skuId();
        po.orderId = e.orderId();
        po.userId = e.userId();
        po.eventType = e.eventType().name();
        po.stockDelta = e.stockDelta();
        po.bizRefId = e.bizRefId();
        po.detail = e.detail();
        po.source = e.source();
        po.occurredAt = e.occurredAt();
        return po;
    }

    private static AuditEvent toDomain(SeckillPos.AuditEventPo po) {
        return new AuditEvent(
                po.eventId, po.campaignId, po.skuId, po.orderId, po.userId,
                AuditEventType.valueOf(po.eventType), po.stockDelta, po.bizRefId,
                po.detail, po.source, po.occurredAt
        );
    }
}
