package com.xfwang1993.seckill.infrastructure.persistence;

import com.xfwang1993.seckill.domain.reconciliation.DiffSeverity;
import com.xfwang1993.seckill.domain.reconciliation.DiffType;
import com.xfwang1993.seckill.domain.reconciliation.ReconciliationDiff;
import com.xfwang1993.seckill.domain.reconciliation.ReconciliationDomain;
import com.xfwang1993.seckill.domain.reconciliation.ReconciliationRepository;
import com.xfwang1993.seckill.domain.reconciliation.ResolutionStatus;
import com.xfwang1993.seckill.infrastructure.persistence.mapper.AuxiliaryTableMapper;
import com.xfwang1993.seckill.infrastructure.persistence.po.SeckillPos;

import java.util.List;
import java.util.Objects;

/**
 * MyBatis-Plus {@link ReconciliationRepository} backed by {@code seckill_reconciliation_diff} (T079).
 */
public final class MybatisReconciliationRepository implements ReconciliationRepository {

    private final AuxiliaryTableMapper mapper;

    public MybatisReconciliationRepository(AuxiliaryTableMapper mapper) {
        this.mapper = Objects.requireNonNull(mapper);
    }

    @Override
    public boolean saveIfAbsent(ReconciliationDiff diff) {
        return mapper.insertDiffIgnore(toPo(diff)) == 1;
    }

    @Override
    public List<ReconciliationDiff> findByDomain(ReconciliationDomain domain) {
        return mapper.selectDiffsByDomain(domain.name()).stream().map(MybatisReconciliationRepository::toDomain).toList();
    }

    @Override
    public List<ReconciliationDiff> findOpenDiffs() {
        return mapper.selectOpenDiffs().stream().map(MybatisReconciliationRepository::toDomain).toList();
    }

    @Override
    public List<ReconciliationDiff> findAll() {
        return mapper.selectAllDiffs().stream().map(MybatisReconciliationRepository::toDomain).toList();
    }

    private static SeckillPos.ReconciliationDiffPo toPo(ReconciliationDiff d) {
        SeckillPos.ReconciliationDiffPo po = new SeckillPos.ReconciliationDiffPo();
        po.diffId = d.diffId();
        po.batchKey = d.batchKey();
        po.domain = d.domain().name();
        po.diffType = d.diffType().name();
        po.severity = d.severity().name();
        po.campaignId = d.campaignId();
        po.skuId = d.skuId();
        po.orderId = d.orderId();
        po.paymentId = d.paymentId();
        po.expectedDetail = d.expectedDetail();
        po.actualDetail = d.actualDetail();
        po.resolutionStatus = d.resolutionStatus().name();
        po.resolvedAt = d.resolvedAt();
        po.createdAt = d.createdAt();
        return po;
    }

    private static ReconciliationDiff toDomain(SeckillPos.ReconciliationDiffPo po) {
        return new ReconciliationDiff(
                po.diffId, po.batchKey,
                ReconciliationDomain.valueOf(po.domain),
                DiffType.valueOf(po.diffType),
                DiffSeverity.valueOf(po.severity),
                po.campaignId, po.skuId, po.orderId, po.paymentId,
                po.expectedDetail, po.actualDetail,
                ResolutionStatus.valueOf(po.resolutionStatus),
                po.resolvedAt, po.createdAt
        );
    }
}
