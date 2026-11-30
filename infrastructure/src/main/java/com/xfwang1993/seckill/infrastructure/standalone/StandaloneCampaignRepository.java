package com.xfwang1993.seckill.infrastructure.standalone;

import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.campaign.CampaignRepository;
import com.xfwang1993.seckill.domain.campaign.CampaignSku;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

import static com.xfwang1993.seckill.infrastructure.standalone.StandaloneTransactionAdapter.locked;

/**
 * Thread-safe in-memory {@link CampaignRepository} enforcing optimistic version guards, T-5m lock cutoffs,
 * and atomic per-SKU record-level stock transitions preserving the 4-term conservation invariant.
 */
public final class StandaloneCampaignRepository implements CampaignRepository {

    private record IdempotencyEntry(long campaignId, String requestHash) {
    }

    private final Map<Long, Campaign> campaigns = new ConcurrentHashMap<>();
    private final Map<Long, Map<String, CampaignSku>> skuTables = new ConcurrentHashMap<>();
    private final Map<String, IdempotencyEntry> idempotencyIndex = new ConcurrentHashMap<>();

    @Override
    public void saveNew(Campaign campaign) {
        locked(() -> {
            StandaloneTransactionAdapter.put(campaigns, campaign.campaignId(), campaign);
            Map<String, CampaignSku> map = new LinkedHashMap<>();
            for (CampaignSku sku : campaign.skus()) {
                map.put(sku.skuId(), sku);
            }
            StandaloneTransactionAdapter.put(skuTables, campaign.campaignId(), map);
        });
    }

    @Override
    public Optional<IdempotentCampaign> findByIdempotencyKey(String idempotencyKey) {
        return locked(() -> {
            IdempotencyEntry entry = idempotencyIndex.get(idempotencyKey);
            if (entry == null) {
                return Optional.empty();
            }
            return findById(entry.campaignId()).map(c -> new IdempotentCampaign(c, entry.requestHash()));
        });
    }

    @Override
    public IdempotentSaveResult saveNewIdempotent(Campaign campaign, String idempotencyKey, String requestHash) {
        return locked(() -> {
            if (idempotencyIndex.containsKey(idempotencyKey)) {
                return IdempotentSaveResult.DUPLICATE_KEY;
            }
            StandaloneTransactionAdapter.put(idempotencyIndex, idempotencyKey, new IdempotencyEntry(campaign.campaignId(), requestHash));
            saveNew(campaign);
            return IdempotentSaveResult.SAVED;
        });
    }

    @Override
    public boolean replaceAllGuarded(Campaign updated, long expectedVersion, Instant lockCutoff) {
        return locked(() -> {
            Campaign current = campaigns.get(updated.campaignId());
            if (current == null || current.canceled() || current.version() != expectedVersion) {
                return false;
            }
            if (!current.startTime().isAfter(lockCutoff) || updated.startTime().isBefore(lockCutoff)) {
                return false;
            }
            StandaloneTransactionAdapter.put(campaigns, updated.campaignId(), updated);
            Map<String, CampaignSku> map = new LinkedHashMap<>();
            for (CampaignSku sku : updated.skus()) {
                map.put(sku.skuId(), sku);
            }
            StandaloneTransactionAdapter.put(skuTables, updated.campaignId(), map);
            return true;
        });
    }

    @Override
    public boolean cancelGuarded(long campaignId, Instant canceledAt, long expectedVersion, Instant lockCutoff) {
        return locked(() -> {
            Campaign current = campaigns.get(campaignId);
            if (current == null || current.canceled() || current.version() != expectedVersion) {
                return false;
            }
            if (!current.startTime().isAfter(lockCutoff)) {
                return false;
            }
            Campaign canceled = new Campaign(
                    current.campaignId(),
                    current.name(),
                    current.startTime(),
                    current.endTime(),
                    true,
                    canceledAt,
                    current.version() + 1,
                    current.createdAt(),
                    canceledAt,
                    findSkusByCampaignId(campaignId)
            );
            StandaloneTransactionAdapter.put(campaigns, campaignId, canceled);
            return true;
        });
    }

    @Override
    public Optional<Campaign> findById(long campaignId) {
        return locked(() -> {
            Campaign base = campaigns.get(campaignId);
            if (base == null) {
                return Optional.empty();
            }
            List<CampaignSku> latestSkus = findSkusByCampaignId(campaignId);
            return Optional.of(new Campaign(
                    base.campaignId(), base.name(), base.startTime(), base.endTime(),
                    base.canceled(), base.canceledAt(), base.version(), base.createdAt(), base.updatedAt(),
                    latestSkus
            ));
        });
    }

    @Override
    public boolean existsById(long campaignId) {
        return locked(() -> campaigns.containsKey(campaignId));
    }

    @Override
    public List<Campaign> findVisibleForCend(Instant serverNow) {
        return locked(() -> {
            List<Campaign> result = new ArrayList<>();
            for (Long id : campaigns.keySet()) {
                findById(id).filter(c -> c.isVisibleInCendListAt(serverNow)).ifPresent(result::add);
            }
            return result;
        });
    }

    @Override
    public List<CampaignSummary> findVisibleSummariesForCend(Instant serverNow) {
        return locked(() -> {
            List<CampaignSummary> result = new ArrayList<>();
            for (Campaign base : campaigns.values()) {
                CampaignSummary summary = new CampaignSummary(
                        base.campaignId(), base.name(), base.startTime(), base.endTime(), base.canceled());
                if (summary.isVisibleInCendListAt(serverNow)) {
                    result.add(summary);
                }
            }
            return result;
        });
    }

    @Override
    public List<Campaign> findPrewarmCandidates(Instant serverNow, Instant startTimeCutoff) {
        return locked(() -> {
            List<Campaign> result = new ArrayList<>();
            for (Long id : campaigns.keySet()) {
                findById(id)
                        .filter(c -> !c.canceled() && c.endTime().isAfter(serverNow) && !c.startTime().isAfter(startTimeCutoff))
                        .ifPresent(result::add);
            }
            return result;
        });
    }

    @Override
    public List<Campaign> findEndedCampaignsBefore(Instant endedBefore) {
        return locked(() -> {
            List<Campaign> result = new ArrayList<>();
            for (Long id : campaigns.keySet()) {
                findById(id).filter(c -> !c.canceled() && !c.endTime().isAfter(endedBefore)).ifPresent(result::add);
            }
            return result;
        });
    }

    @Override
    public List<Campaign> findAll() {
        return locked(() -> {
            List<Campaign> result = new ArrayList<>();
            for (Long id : campaigns.keySet()) {
                findById(id).ifPresent(result::add);
            }
            return result;
        });
    }

    @Override
    public Optional<CampaignSku> findSku(long campaignId, String skuId) {
        return locked(() -> {
            Map<String, CampaignSku> map = skuTables.get(campaignId);
            return map == null ? Optional.empty() : Optional.ofNullable(map.get(skuId));
        });
    }

    @Override
    public List<CampaignSku> findSkusByCampaignId(long campaignId) {
        return locked(() -> {
            Map<String, CampaignSku> map = skuTables.get(campaignId);
            if (map == null) {
                return List.of();
            }
            return List.copyOf(map.values());
        });
    }

    @Override
    public boolean deductOneStock(long campaignId, String skuId) {
        return locked(() -> {
            Map<String, CampaignSku> map = skuTables.get(campaignId);
            if (map == null) {
                return false;
            }
            CampaignSku sku = map.get(skuId);
            if (sku == null || sku.remainingStock() < 1) {
                return false;
            }
            StandaloneTransactionAdapter.put(map, skuId, sku.withDeductedOne());
            return true;
        });
    }

    @Override
    public boolean confirmPaidStock(long campaignId, String skuId) {
        return locked(() -> {
            Map<String, CampaignSku> map = skuTables.get(campaignId);
            if (map == null) {
                return false;
            }
            CampaignSku sku = map.get(skuId);
            if (sku == null || sku.pendingStock() < 1) {
                return false;
            }
            StandaloneTransactionAdapter.put(map, skuId, sku.withConfirmedPaidOne());
            return true;
        });
    }

    @Override
    public boolean restoreOneStock(long campaignId, String skuId) {
        return locked(() -> {
            Map<String, CampaignSku> map = skuTables.get(campaignId);
            if (map == null) {
                return false;
            }
            CampaignSku sku = map.get(skuId);
            if (sku == null || sku.pendingStock() < 1) {
                return false;
            }
            StandaloneTransactionAdapter.put(map, skuId, sku.withRestoredOne());
            return true;
        });
    }

    @Override
    public boolean incrementExternalDeductedStock(long campaignId, String skuId) {
        return locked(() -> {
            Map<String, CampaignSku> map = skuTables.get(campaignId);
            if (map == null) {
                return false;
            }
            CampaignSku sku = map.get(skuId);
            if (sku == null || sku.externalDeductedStock() >= sku.totalStock() || sku.externalDeductedStock() >= sku.soldStock()) {
                return false;
            }
            StandaloneTransactionAdapter.put(map, skuId, sku.withExternalDeductedOne());
            return true;
        });
    }

    @Override
    public void lockSkuRow(long campaignId, String skuId) {
        locked(() -> {
            // Standalone transactions are globally serialized under StandaloneTransactionAdapter.locked().
        });
    }

}
