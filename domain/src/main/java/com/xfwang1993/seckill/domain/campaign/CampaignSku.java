package com.xfwang1993.seckill.domain.campaign;

import com.xfwang1993.seckill.domain.shared.DomainException;
import com.xfwang1993.seckill.domain.shared.Money;

import java.util.Objects;

/**
 * Campaign SKU allocation and four-counter stock ledger enforcing conservation invariants (data-model.md §2.2).
 */
public record CampaignSku(
        long campaignId,
        String skuId,
        Money activityPrice,
        int perUserLimit,
        int totalStock,
        int remainingStock,
        int pendingStock,
        int soldStock,
        int externalDeductedStock,
        long version
) {

    public static final int FIXED_PER_USER_LIMIT = 1;
    public static final int MIN_TOTAL_STOCK = 1;
    public static final int MAX_TOTAL_STOCK = 100;

    public CampaignSku {
        if (campaignId <= 0) {
            throw DomainException.invalidParameter("campaignId", "活动 ID 必须为正整数");
        }
        if (skuId == null || skuId.isBlank() || skuId.length() > 64) {
            throw DomainException.invalidParameter("skuId", "SKU ID 必填且长度不超过 64");
        }
        Objects.requireNonNull(activityPrice, "activityPrice must not be null");
        if (perUserLimit != FIXED_PER_USER_LIMIT) {
            throw DomainException.invalidParameter("perUserLimit", "本期固定每人限购 1 件");
        }
        if (totalStock < MIN_TOTAL_STOCK || totalStock > MAX_TOTAL_STOCK) {
            throw DomainException.invalidParameter("totalStock", "单 SKU 活动库存须为 1..100 的整数");
        }
        if (remainingStock < 0 || remainingStock > totalStock) {
            throw new IllegalArgumentException("remainingStock out of bounds: " + remainingStock);
        }
        if (pendingStock < 0 || soldStock < 0 || soldStock > totalStock) {
            throw new IllegalArgumentException("pendingStock/soldStock out of bounds");
        }
        if (soldStock + pendingStock + remainingStock != totalStock) {
            throw new IllegalArgumentException("Stock conservation invariant violated: sold(" + soldStock
                    + ") + pending(" + pendingStock + ") + remaining(" + remainingStock
                    + ") != total(" + totalStock + ")");
        }
        if (externalDeductedStock < 0 || externalDeductedStock > soldStock || externalDeductedStock > totalStock) {
            throw new IllegalArgumentException("externalDeductedStock invariant violated: " + externalDeductedStock);
        }
        if (version < 0) {
            throw new IllegalArgumentException("version must be >= 0");
        }
    }

    public static CampaignSku createNew(long campaignId, String skuId, Money activityPrice, int totalStock) {
        return new CampaignSku(
                campaignId,
                skuId.trim(),
                activityPrice,
                FIXED_PER_USER_LIMIT,
                totalStock,
                totalStock,
                0,
                0,
                0,
                0L
        );
    }

    public StockIndicator stockIndicator() {
        return StockIndicator.fromRemainingStock(remainingStock);
    }

    public CampaignSku withDeductedOne() {
        if (remainingStock < 1) {
            throw new IllegalStateException("Cannot deduct when remainingStock < 1");
        }
        return new CampaignSku(
                campaignId, skuId, activityPrice, perUserLimit, totalStock,
                remainingStock - 1, pendingStock + 1, soldStock, externalDeductedStock, version + 1
        );
    }

    public CampaignSku withConfirmedPaidOne() {
        if (pendingStock < 1) {
            throw new IllegalStateException("Cannot confirm paid when pendingStock < 1");
        }
        return new CampaignSku(
                campaignId, skuId, activityPrice, perUserLimit, totalStock,
                remainingStock, pendingStock - 1, soldStock + 1, externalDeductedStock, version + 1
        );
    }

    public CampaignSku withRestoredOne() {
        if (pendingStock < 1) {
            throw new IllegalStateException("Cannot restore when pendingStock < 1");
        }
        return new CampaignSku(
                campaignId, skuId, activityPrice, perUserLimit, totalStock,
                remainingStock + 1, pendingStock - 1, soldStock, externalDeductedStock, version + 1
        );
    }

    public CampaignSku withExternalDeductedOne() {
        if (externalDeductedStock >= totalStock || externalDeductedStock >= soldStock) {
            throw new IllegalStateException("Cannot exceed soldStock/totalStock for external deduction");
        }
        return new CampaignSku(
                campaignId, skuId, activityPrice, perUserLimit, totalStock,
                remainingStock, pendingStock, soldStock, externalDeductedStock + 1, version + 1
        );
    }
}
