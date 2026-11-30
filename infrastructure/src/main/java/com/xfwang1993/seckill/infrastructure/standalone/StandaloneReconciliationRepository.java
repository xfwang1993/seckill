package com.xfwang1993.seckill.infrastructure.standalone;

import com.xfwang1993.seckill.domain.reconciliation.DiffSeverity;
import com.xfwang1993.seckill.domain.reconciliation.DiffType;
import com.xfwang1993.seckill.domain.reconciliation.ReconciliationDiff;
import com.xfwang1993.seckill.domain.reconciliation.ReconciliationDomain;
import com.xfwang1993.seckill.domain.reconciliation.ReconciliationRepository;
import com.xfwang1993.seckill.domain.reconciliation.ResolutionStatus;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static com.xfwang1993.seckill.infrastructure.standalone.StandaloneTransactionAdapter.locked;

/**
 * Thread-safe standalone {@link ReconciliationRepository} supporting dedup + lifecycle updates (T079, T108).
 */
public final class StandaloneReconciliationRepository implements ReconciliationRepository {

    private record Key(ReconciliationDomain domain, DiffType type,
                       long orderId, String paymentId, Long campaignId, String skuId) {}

    private final Map<Key, ReconciliationDiff> byDedup = new ConcurrentHashMap<>();

    @Override
    public boolean saveIfAbsent(ReconciliationDiff diff) {
        return locked(() -> StandaloneTransactionAdapter.insert(byDedup, keyOf(diff), diff));
    }

    @Override
    public UpsertResult upsertDiff(ReconciliationDiff diff, Instant now) {
        return locked(() -> {
            Key key = keyOf(diff);
            ReconciliationDiff existing = byDedup.get(key);
            if (existing == null) {
                StandaloneTransactionAdapter.put(byDedup, key, diff);
                return UpsertResult.INSERTED;
            }
            boolean escalated = severityRank(diff.severity()) > severityRank(existing.severity());
            boolean resolved = existing.resolutionStatus() == ResolutionStatus.OPEN
                    && diff.resolutionStatus() == ResolutionStatus.AUTO_HEALED;
            if (!escalated && !resolved) {
                return UpsertResult.UNCHANGED;
            }
            ReconciliationDiff updated = new ReconciliationDiff(
                    existing.diffId(),
                    diff.batchKey(),
                    existing.domain(),
                    existing.diffType(),
                    escalated ? diff.severity() : existing.severity(),
                    existing.campaignId() != null ? existing.campaignId() : diff.campaignId(),
                    existing.skuId() != null ? existing.skuId() : diff.skuId(),
                    existing.orderId(),
                    existing.paymentId(),
                    existing.expectedDetail(),
                    diff.actualDetail(),
                    resolved ? ResolutionStatus.AUTO_HEALED : existing.resolutionStatus(),
                    resolved ? (diff.resolvedAt() != null ? diff.resolvedAt() : now) : existing.resolvedAt(),
                    existing.createdAt()
            );
            StandaloneTransactionAdapter.put(byDedup, key, updated);
            return escalated ? UpsertResult.ESCALATED : UpsertResult.RESOLVED;
        });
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
        return locked(() -> {
            Key key = new Key(domain, diffType, orderId, paymentId == null ? "" : paymentId,
                    orderId == 0 ? campaignId : null, orderId == 0 ? skuId : null);
            ReconciliationDiff existing = byDedup.get(key);
            if (existing == null || existing.resolutionStatus() != ResolutionStatus.OPEN) {
                return false;
            }
            ReconciliationDiff updated = new ReconciliationDiff(
                    existing.diffId(), existing.batchKey(), existing.domain(), existing.diffType(),
                    existing.severity(), existing.campaignId(), existing.skuId(), existing.orderId(), existing.paymentId(),
                    existing.expectedDetail(), actualDetail, ResolutionStatus.AUTO_HEALED, resolvedAt, existing.createdAt()
            );
            StandaloneTransactionAdapter.put(byDedup, key, updated);
            return true;
        });
    }

    @Override
    public List<ReconciliationDiff> findByDomain(ReconciliationDomain domain) {
        return locked(() -> byDedup.values().stream().filter(d -> d.domain() == domain).toList());
    }

    @Override
    public List<ReconciliationDiff> findOpenDiffs() {
        return locked(() -> byDedup.values().stream().filter(d -> d.resolutionStatus() == ResolutionStatus.OPEN).toList());
    }

    @Override
    public List<ReconciliationDiff> findAll() {
        return locked(() -> List.copyOf(byDedup.values()));
    }

    private static Key keyOf(ReconciliationDiff diff) {
        return new Key(diff.domain(), diff.diffType(), diff.orderId(), diff.paymentId(),
                diff.orderId() == 0 ? diff.campaignId() : null, diff.orderId() == 0 ? diff.skuId() : null);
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
}
