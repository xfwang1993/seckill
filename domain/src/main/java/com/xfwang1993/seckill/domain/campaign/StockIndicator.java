package com.xfwang1993.seckill.domain.campaign;

/**
 * C-end stock visibility indicator; numeric stock counts are never exposed to C-end users (BR-17).
 */
public enum StockIndicator {
    IN_STOCK,
    SOLD_OUT;

    public static StockIndicator fromRemainingStock(int remainingStock) {
        return remainingStock > 0 ? IN_STOCK : SOLD_OUT;
    }
}
