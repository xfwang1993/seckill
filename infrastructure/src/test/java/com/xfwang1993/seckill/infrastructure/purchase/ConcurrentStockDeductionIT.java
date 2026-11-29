package com.xfwang1993.seckill.infrastructure.purchase;

import com.xfwang1993.seckill.infrastructure.MiddlewareFixtureIT;
import org.junit.jupiter.api.Test;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

public class ConcurrentStockDeductionIT extends MiddlewareFixtureIT {
    @Test
    public void noOversellAndIndependentCampaignStock() throws Exception {
        challenge(campaign(100), 10_000, 100);
        challenge(campaign(1), 1_000, 1);
        long first = campaign(1);
        long second = campaign(1);
        concurrent(2, index -> purchase(index == 0 ? first : second, "same-buyer"));
        assertEquals(2, messages.size());
        concurrent(2, index -> assertTrue(create.execute(messages.remove()).isPresent()));
        for (long id : List.of(first, second)) {
            assertEquals(1, orders.findByCampaignId(id).size());
            assertEquals(0, quota.getCurrentStock(id, SKU).orElseThrow());
        }
    }

    private void challenge(long id, int buyers, int stock) throws Exception {
        AtomicInteger declined = new AtomicInteger();
        concurrent(buyers, i -> {
            if (purchase(id, "buyer-" + i).ticketId().startsWith("F1.")) declined.incrementAndGet();
        });
        assertEquals(buyers - stock, declined.get());
        assertEquals(stock, messages.size());
        concurrent(stock, i -> assertTrue(create.execute(messages.remove()).isPresent()));
        assertEquals(stock, orders.findByCampaignId(id).size());
        assertEquals(stock, campaigns.findSku(id, SKU).orElseThrow().pendingStock());
        assertEquals(0, campaigns.findSku(id, SKU).orElseThrow().remainingStock());
        assertEquals(0, quota.getCurrentStock(id, SKU).orElseThrow());
        assertEquals(0, quota.countInFlightReservations(id, SKU));
    }

    @Test
    void deductionAcquiresOnlyThePrimaryRecordLock() {
        long id = campaign(1);
        transactions.executeWithoutResult(tx -> {
            assertTrue(campaigns.deductOneStock(id, SKU));
            assertEquals(List.of("PRIMARY X,REC_NOT_GAP"), jdbc.queryForList("""
                    SELECT CONCAT(INDEX_NAME, ' ', LOCK_MODE) FROM performance_schema.data_locks
                    WHERE OBJECT_SCHEMA = DATABASE() AND OBJECT_NAME = 'seckill_campaign_sku'
                      AND LOCK_TYPE = 'RECORD' AND THREAD_ID = PS_CURRENT_THREAD_ID()
                    """, String.class));
            tx.setRollbackOnly();
        });
    }
}
