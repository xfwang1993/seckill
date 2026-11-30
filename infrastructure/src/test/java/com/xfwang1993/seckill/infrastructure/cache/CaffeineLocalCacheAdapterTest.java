package com.xfwang1993.seckill.infrastructure.cache;

import com.xfwang1993.seckill.domain.campaign.StockIndicator;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;

class CaffeineLocalCacheAdapterTest {
    @Test void anotherNodeSeesRestoredStockWithinOneSecondWithoutInvalidation() throws InterruptedException {
        var reader = new CaffeineLocalCacheAdapter();
        var source = new AtomicReference<>(StockIndicator.SOLD_OUT);
        assertEquals(StockIndicator.SOLD_OUT, reader.getStockIndicator(1, "sku", source::get));
        source.set(StockIndicator.IN_STOCK);
        long deadline = System.nanoTime() + Duration.ofSeconds(1).toNanos();
        while (reader.getStockIndicator(1, "sku", source::get) == StockIndicator.SOLD_OUT && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertEquals(StockIndicator.IN_STOCK, reader.getStockIndicator(1, "sku", source::get));
    }
}
