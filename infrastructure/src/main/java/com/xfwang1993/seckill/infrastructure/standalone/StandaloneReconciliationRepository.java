package com.xfwang1993.seckill.infrastructure.standalone;

import com.xfwang1993.seckill.domain.reconciliation.DiffType;
import com.xfwang1993.seckill.domain.reconciliation.ReconciliationDiff;
import com.xfwang1993.seckill.domain.reconciliation.ReconciliationDomain;
import com.xfwang1993.seckill.domain.reconciliation.ReconciliationRepository;
import com.xfwang1993.seckill.domain.reconciliation.ResolutionStatus;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static com.xfwang1993.seckill.infrastructure.standalone.StandaloneTransactionAdapter.locked;

/**
 * Thread-safe standalone {@link ReconciliationRepository} deduplicating on {@code (domain, diffType, orderId, paymentId)}.
 */
public final class StandaloneReconciliationRepository implements ReconciliationRepository {

    private record Key(ReconciliationDomain domain, DiffType type,
                       long orderId, String paymentId, Long campaignId, String skuId) {}

    private final Map<Key, ReconciliationDiff> byDedup = new ConcurrentHashMap<>();

    @Override
    public boolean saveIfAbsent(ReconciliationDiff diff) {
        return locked(() -> {
            Key key = new Key(diff.domain(), diff.diffType(), diff.orderId(), diff.paymentId(),
                    diff.orderId() == 0 ? diff.campaignId() : null, diff.orderId() == 0 ? diff.skuId() : null);
            return StandaloneTransactionAdapter.insert(byDedup, key, diff);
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
}
