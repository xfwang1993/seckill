package com.xfwang1993.seckill.domain.campaign;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * Campaign and campaign-SKU authoritative persistence contract.
 */
public interface CampaignRepository {

    void saveNew(Campaign campaign);

    /**
     * Atomically replaces campaign metadata and SKU rows guarded by {@code expectedVersion}
     * and {@code start_time > lockCutoff} (BR-3).
     *
     * @return true if the guarded update succeeded, false if locked/concurrently modified
     */
    boolean replaceAllGuarded(Campaign updated, long expectedVersion, Instant lockCutoff);

    /**
     * Atomically cancels campaign guarded by {@code expectedVersion}, {@code canceled=0}, and {@code start_time > lockCutoff}.
     */
    boolean cancelGuarded(long campaignId, Instant canceledAt, long expectedVersion, Instant lockCutoff);

    Optional<Campaign> findById(long campaignId);

    List<Campaign> findVisibleForCend(Instant serverNow);

    List<Campaign> findPrewarmCandidates(Instant serverNow, Instant startTimeCutoff);

    List<Campaign> findEndedCampaignsBefore(Instant endedBefore);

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
}
