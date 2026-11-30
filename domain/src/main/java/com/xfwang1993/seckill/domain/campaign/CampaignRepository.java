package com.xfwang1993.seckill.domain.campaign;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * Campaign and campaign-SKU authoritative persistence contract.
 */
public interface CampaignRepository {

    /** Lightweight campaign projection without loading SKU rows (T120). */
    record CampaignSummary(long campaignId, String name, Instant startTime, Instant endTime, boolean canceled) {
        public CampaignStatus statusAt(Instant serverNow) {
            if (canceled) {
                return CampaignStatus.CANCELED;
            }
            if (serverNow.isBefore(startTime)) {
                return CampaignStatus.NOT_STARTED;
            }
            if (serverNow.isBefore(endTime)) {
                return CampaignStatus.IN_PROGRESS;
            }
            return CampaignStatus.ENDED;
        }

        public boolean isVisibleInCendListAt(Instant serverNow) {
            CampaignStatus status = statusAt(serverNow);
            return status == CampaignStatus.NOT_STARTED || status == CampaignStatus.IN_PROGRESS;
        }
    }

    /** Idempotent campaign creation lookup result (T121). */
    record IdempotentCampaign(Campaign campaign, String requestHash) {
    }

    enum IdempotentSaveResult {
        SAVED,
        DUPLICATE_KEY
    }

    void saveNew(Campaign campaign);

    default Optional<IdempotentCampaign> findByIdempotencyKey(String idempotencyKey) {
        return Optional.empty();
    }

    default IdempotentSaveResult saveNewIdempotent(Campaign campaign, String idempotencyKey, String requestHash) {
        saveNew(campaign);
        return IdempotentSaveResult.SAVED;
    }

    /**
     * Atomically replaces campaign metadata and SKU rows guarded by {@code expectedVersion}
     * and {@code start_time > lockCutoff} (BR-3, T110).
     *
     * @return true if the guarded update succeeded, false if locked/concurrently modified
     */
    boolean replaceAllGuarded(Campaign updated, long expectedVersion, Instant lockCutoff);

    /**
     * Atomically cancels campaign guarded by {@code expectedVersion}, {@code canceled=0}, and {@code start_time > lockCutoff}.
     */
    boolean cancelGuarded(long campaignId, Instant canceledAt, long expectedVersion, Instant lockCutoff);

    Optional<Campaign> findById(long campaignId);

    default boolean existsById(long campaignId) {
        return findById(campaignId).isPresent();
    }

    List<Campaign> findVisibleForCend(Instant serverNow);

    default List<CampaignSummary> findVisibleSummariesForCend(Instant serverNow) {
        return findVisibleForCend(serverNow).stream()
                .map(c -> new CampaignSummary(c.campaignId(), c.name(), c.startTime(), c.endTime(), c.canceled()))
                .toList();
    }

    List<Campaign> findPrewarmCandidates(Instant serverNow, Instant startTimeCutoff);

    List<Campaign> findEndedCampaignsBefore(Instant endedBefore);

    /** Paginated ended campaign scan for cross-node L3 final reconciliation (T118). */
    default List<Campaign> findEndedCampaignsBefore(Instant endedBefore, long afterCampaignId, int limit) {
        return findEndedCampaignsBefore(endedBefore).stream()
                .filter(c -> c.campaignId() > afterCampaignId)
                .sorted(java.util.Comparator.comparingLong(Campaign::campaignId))
                .limit(limit)
                .toList();
    }

    /** Active or recently ended campaigns since {@code endedAfter} for scoped L2/T+1 scans (T118, T131). */
    default List<Campaign> findCampaignsActiveOrEndedSince(Instant endedAfter) {
        return findAll().stream()
                .filter(c -> !c.canceled() && !c.endTime().isBefore(endedAfter))
                .sorted(java.util.Comparator.comparingLong(Campaign::campaignId))
                .toList();
    }

    List<Campaign> findAll();

    Optional<CampaignSku> findSku(long campaignId, String skuId);

    List<CampaignSku> findSkusByCampaignId(long campaignId);

    /**
     * Atomic record-lock stock deduction: {@code remaining_stock = remaining_stock - 1, pending_stock = pending_stock + 1}
     * guarded by {@code remaining_stock >= 1}.
     */
    boolean deductOneStock(long campaignId, String skuId);

    /**
     * Atomic transition on order paid: {@code pending_stock = pending_stock - 1, sold_stock = sold_stock + 1}.
     */
    boolean confirmPaidStock(long campaignId, String skuId);

    /**
     * Atomic local stock restoration on cancel: {@code remaining_stock = remaining_stock + 1, pending_stock = pending_stock - 1}.
     */
    boolean restoreOneStock(long campaignId, String skuId);

    /**
     * Increments {@code external_deducted_stock} guarded by {@code external_deducted_stock < total_stock}.
     */
    boolean incrementExternalDeductedStock(long campaignId, String skuId);

    /**
     * Acquires the primary-key record lock ({@code X,REC_NOT_GAP}) on {@code seckill_campaign_sku}
     * inside an active transaction to serialize rare terminal abort/recovery decisions with order creation.
     */
    default void lockSkuRow(long campaignId, String skuId) {
    }
}
