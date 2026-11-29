package com.xfwang1993.seckill.application.port;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;

/**
 * Outbound port to the external product & inventory system (C-13, FR-1.7, FR-4.2, FR-10.9, AC-27).
 * Never invoked to increase external stock on order cancellation (FR-13.5).
 */
public interface InventorySystemPort {

    record SkuDisplayInfo(String skuId, String skuName, String imageUrl, boolean exists) {
    }

    enum DeductStatus {
        DEDUCTED,
        ALREADY_DEDUCTED,
        INSUFFICIENT,
        RETRYABLE_ERROR
    }

    record DeductChannelResult(DeductStatus status, String externalDeductId, String errorMessage) {
        public boolean isSuccess() {
            return status == DeductStatus.DEDUCTED || status == DeductStatus.ALREADY_DEDUCTED;
        }
    }

    record ExternalDeductionLedgerItem(
            long orderId,
            long campaignId,
            String skuId,
            int quantity,
            String externalDeductId,
            Instant deductedAt
    ) {
    }

    /**
     * Batch queries SKU display info and existence (does not check external quota, C-13).
     */
    Map<String, SkuDisplayInfo> batchGetSkuInfo(Collection<String> skuIds);

    /**
     * Offline channel inventory deduction triggered only after {@code PAID}, idempotent by {@code orderId}.
     */
    DeductChannelResult deductChannelInventory(long orderId, long campaignId, String skuId, int quantity, Instant paidAt);

    /**
     * Queries external deduction ledger for L3/T+1 reconciliation.
     */
    List<ExternalDeductionLedgerItem> queryChannelDeductionLedger(long campaignId, String skuId, Instant start, Instant end);
}
