package com.xfwang1993.seckill.infrastructure.purchase;

import com.xfwang1993.seckill.application.campaign.QueryCampaignInventoryUseCase;
import com.xfwang1993.seckill.application.port.PurchaseQueuePort;
import com.xfwang1993.seckill.domain.purchase.PurchaseTicketView;
import com.xfwang1993.seckill.domain.purchase.TicketStatus;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.infrastructure.MiddlewareFixtureIT;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

/**
 * End-to-end concurrent stock deduction verification (AC-1, AC-4, T039, T111):
 * runs consumer workers concurrently alongside submitters, polls EVERY issued ticket via
 * {@code QueryPurchaseResultUseCase} within 10s, asserts terminal fail codes & distinct order IDs,
 * and cross-checks {@code QueryCampaignInventoryUseCase}.
 */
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
            assertEquals(new QueryCampaignInventoryUseCase.InventorySnapshotView(1, 0, 1, 0),
                    queryInventory.execute(id, SKU).summary());
            assertEquals(0, quota.getCurrentStock(id, SKU).orElseThrow());
        }
    }

    private void challenge(long id, int buyers, int stock) throws Exception {
        record IssuedTicket(String userId, String ticketId) {}
        List<IssuedTicket> issued = Collections.synchronizedList(new ArrayList<>(buyers));
        AtomicBoolean submitting = new AtomicBoolean(true);

        // Run real concurrent consumer threads alongside submitters (T111).
        ExecutorService consumers = Executors.newFixedThreadPool(8);
        List<Future<?>> consumerTasks = new ArrayList<>();
        for (int w = 0; w < 8; w++) {
            consumerTasks.add(consumers.submit(() -> {
                while (submitting.get() || !messages.isEmpty()) {
                    PurchaseQueuePort.OrderCreateMessage msg = messages.poll(5, TimeUnit.MILLISECONDS);
                    if (msg != null) {
                        create.execute(msg);
                    }
                }
                return null;
            }));
        }

        long burstStartNanos = System.nanoTime();
        try {
            concurrent(buyers, i -> {
                String userId = "buyer-" + i;
                var result = purchase(id, userId);
                assertNotNull(result.ticketId());
                issued.add(new IssuedTicket(userId, result.ticketId()));
            });
        } finally {
            submitting.set(false);
            for (Future<?> task : consumerTasks) {
                task.get(60, TimeUnit.SECONDS);
            }
            consumers.shutdown();
        }
        long burstElapsedSec = Duration.ofNanos(System.nanoTime() - burstStartNanos).toSeconds();
        assertTrue(burstElapsedSec <= 60, "Burst & consume took too long: " + burstElapsedSec + "s");

        // Poll every issued ticket through QueryPurchaseResultUseCase and assert terminal invariants (T111).
        int succeeded = 0;
        int failed = 0;
        Set<Long> distinctOrders = ConcurrentHashMap.newKeySet();
        for (IssuedTicket entry : issued) {
            long pollStart = System.nanoTime();
            PurchaseTicketView view = queryTicket.execute(entry.userId(), entry.ticketId());
            while (view.status() == TicketStatus.QUEUED && Duration.ofNanos(System.nanoTime() - pollStart).toSeconds() < 10) {
                Thread.sleep(5);
                view = queryTicket.execute(entry.userId(), entry.ticketId());
            }
            assertTrue(Duration.ofNanos(System.nanoTime() - pollStart).toSeconds() <= 10,
                    "Ticket did not reach terminal state within 10s: " + view);
            if (view.status() == TicketStatus.SUCCEEDED) {
                succeeded++;
                assertNotNull(view.orderId());
                assertTrue(distinctOrders.add(view.orderId()));
            } else {
                assertEquals(TicketStatus.FAILED, view.status());
                assertEquals(BusinessErrorCode.OUT_OF_STOCK, view.failCode());
                failed++;
            }
        }

        assertEquals(stock, succeeded);
        assertEquals(buyers - stock, failed);
        assertEquals(stock, orders.findByCampaignId(id).size());
        assertEquals(new QueryCampaignInventoryUseCase.InventorySnapshotView(stock, 0, stock, 0),
                queryInventory.execute(id, SKU).summary());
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
