package com.xfwang1993.seckill.infrastructure.persistence;

import com.xfwang1993.seckill.domain.reconciliation.DiffSeverity;
import com.xfwang1993.seckill.domain.reconciliation.DiffType;
import com.xfwang1993.seckill.domain.reconciliation.ReconciliationDiff;
import com.xfwang1993.seckill.domain.reconciliation.ReconciliationDomain;
import com.xfwang1993.seckill.domain.reconciliation.ReconciliationRepository;
import com.xfwang1993.seckill.domain.reconciliation.ResolutionStatus;
import com.xfwang1993.seckill.infrastructure.persistence.mapper.AuxiliaryTableMapper;
import com.xfwang1993.seckill.infrastructure.persistence.po.SeckillPos;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * MyBatis-Plus {@link ReconciliationRepository} backed by {@code seckill_reconciliation_diff} (T079, T108).
 */
public final class MybatisReconciliationRepository implements ReconciliationRepository {

    private final AuxiliaryTableMapper mapper;

    public MybatisReconciliationRepository(AuxiliaryTableMapper mapper) {
        this.mapper = Objects.requireNonNull(mapper);
    }

    @Override
    public boolean saveIfAbsent(ReconciliationDiff diff) {
        return mapper.insertDiffIgnore(toPo(diff, diff.createdAt())) == 1;
    }

    @Override
    public UpsertResult upsertDiff(ReconciliationDiff diff, Instant now) {
        Instant effectiveNow = now != null ? now : diff.createdAt();
        if (mapper.insertDiffIgnore(toPo(diff, effectiveNow)) == 1) {
            return UpsertResult.INSERTED;
        }
        long scopeCampaign = diff.orderId() == 0 ? (diff.campaignId() == null ? 0L : diff.campaignId()) : 0L;
        String scopeSku = diff.orderId() == 0 ? (diff.skuId() == null ? "" : diff.skuId()) : "";
        SeckillPos.ReconciliationDiffPo existing = mapper.selectDiffByDedup(
                diff.domain().name(), diff.diffType().name(), diff.orderId(), diff.paymentId(),
                scopeCampaign, scopeSku);
        if (existing == null) {
            return UpsertResult.UNCHANGED;
        }
        DiffSeverity existingSev = DiffSeverity.valueOf(existing.severity);
        ResolutionStatus existingStatus = ResolutionStatus.valueOf(existing.resolutionStatus);
        boolean severityEscalated = severityRank(diff.severity()) > severityRank(existingSev);
        boolean newlyResolved = existingStatus == ResolutionStatus.OPEN
                && diff.resolutionStatus() == ResolutionStatus.AUTO_HEALED;

        if (!severityEscalated && !newlyResolved) {
            return UpsertResult.UNCHANGED;
        }

        SeckillPos.ReconciliationDiffPo update = new SeckillPos.ReconciliationDiffPo();
        update.diffId = existing.diffId;
        update.batchKey = diff.batchKey();
        update.severity = severityEscalated ? diff.severity().name() : existing.severity;
        update.campaignId = diff.campaignId();
        update.skuId = diff.skuId();
        update.actualDetail = diff.actualDetail();
        update.resolutionStatus = newlyResolved ? ResolutionStatus.AUTO_HEALED.name() : existing.resolutionStatus;
        update.resolvedAt = newlyResolved ? (diff.resolvedAt() != null ? diff.resolvedAt() : effectiveNow) : existing.resolvedAt;
        update.updatedAt = effectiveNow;
        mapper.updateDiffLifecycle(update);
        return severityEscalated ? UpsertResult.ESCALATED : UpsertResult.RESOLVED;
    }

    @Override
    public boolean markResolved(
            ReconciliationDomain domain,
            DiffType diffType,
            long orderId,
            String paymentId,
            Long campaignId,
            String skuId,
            String actualDetail,
            Instant resolvedAt) {
        long scopeCampaign = orderId == 0 ? (campaignId == null ? 0L : campaignId) : 0L;
        String scopeSku = orderId == 0 ? (skuId == null ? "" : skuId) : "";
        String safePayId = paymentId == null ? "" : paymentId;
        return mapper.markDiffResolved(
                domain.name(), diffType.name(), orderId, safePayId,
                scopeCampaign, scopeSku, actualDetail, resolvedAt) > 0;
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

    private static int severityRank(DiffSeverity severity) {
        return switch (severity) {
            case P0 -> 4;
            case P1 -> 3;
            case P2 -> 2;
            case WARN -> 1;
            case INFO -> 0;
        };
    }

    private static SeckillPos.ReconciliationDiffPo toPo(ReconciliationDiff d, Instant updatedAt) {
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
        po.updatedAt = updatedAt;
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
