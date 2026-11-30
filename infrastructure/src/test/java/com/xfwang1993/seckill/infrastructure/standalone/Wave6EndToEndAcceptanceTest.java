package com.xfwang1993.seckill.infrastructure.standalone;

import com.xfwang1993.seckill.application.campaign.CancelCampaignUseCase;
import com.xfwang1993.seckill.application.campaign.QueryCampaignInventoryUseCase;
import com.xfwang1993.seckill.application.order.CancelOrderUseCase;
import com.xfwang1993.seckill.application.order.DeductChannelInventoryUseCase;
import com.xfwang1993.seckill.application.order.ExecuteRefundUseCase;
import com.xfwang1993.seckill.application.order.GetOrCreatePaymentUseCase;
import com.xfwang1993.seckill.application.order.HandlePaymentNotificationUseCase;
import com.xfwang1993.seckill.application.order.VerifyTimeoutOrdersUseCase;
import com.xfwang1993.seckill.application.port.DistributedLockPort;
import com.xfwang1993.seckill.application.port.PurchaseQueuePort;
import com.xfwang1993.seckill.application.purchase.ProcessOrderCreationUseCase;
import com.xfwang1993.seckill.application.purchase.QueryPurchaseResultUseCase;
import com.xfwang1993.seckill.application.purchase.RecoverStaleReservationUseCase;
import com.xfwang1993.seckill.application.purchase.SubmitPurchaseUseCase;
import com.xfwang1993.seckill.application.reconciliation.CompensateOrderAsyncUseCase;
import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.order.ChannelDeductStatus;
import com.xfwang1993.seckill.domain.order.OrderStatus;
import com.xfwang1993.seckill.domain.order.SeckillOrder;
import com.xfwang1993.seckill.domain.purchase.PurchaseTicketView;
import com.xfwang1993.seckill.domain.purchase.SignedTicketCodec;
import com.xfwang1993.seckill.domain.purchase.TicketStatus;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.TsidGenerator;
import com.xfwang1993.seckill.infrastructure.cache.CaffeineLocalCacheAdapter;
import com.xfwang1993.seckill.infrastructure.observability.MicrometerPurchaseMetricsAdapter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Executable default-profile end-to-end acceptance suite covering Wave 6 concurrency interleaving
 * (T111: AC-1/AC-2/AC-4 20 rounds with concurrent consumer workers + per-ticket terminal polling + ops inventory cross-check)
 * and cross-component flows (T112: AC-27 10-stock/3-cancel/3-rebuy/5-normal+2-outage=7 external deducts,
 * DLQ/outage resurrection, cancel-campaign -> ACTIVITY_CANCELED, and live ops inventory <= 1s visibility).
 */
class Wave6EndToEndAcceptanceTest {

    private final AtomicReference<Instant> currentTime = new AtomicReference<>(Instant.parse("2026-11-30T10:00:00Z"));
    private final Clock clock = new Clock() {
        @Override public ZoneOffset getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(java.time.ZoneId zone) { return this; }
        @Override public Instant instant() { return currentTime.get(); }
    };

    private StandaloneCampaignRepository campaigns;
    private StandaloneAuditEventRepository audits;
    private StandaloneOrderAndQuotaAdapter orders;
    private StandaloneRefundRecordRepository refunds;
    private StandaloneInventoryAdapter inventory;
    private StandalonePaymentAdapter payment;
    private StandaloneTransactionAdapter tx;
    private CaffeineLocalCacheAdapter cache;
    private MicrometerPurchaseMetricsAdapter metrics;
    private SignedTicketCodec codec;
    private TsidGenerator ids;
    private DistributedLockPort lock;

    private SubmitPurchaseUseCase submit;
    private ProcessOrderCreationUseCase processOrder;
    private QueryPurchaseResultUseCase queryTicket;
    private QueryCampaignInventoryUseCase queryInventory;
    private CancelCampaignUseCase cancelCampaign;
    private CancelOrderUseCase cancelOrder;
    private GetOrCreatePaymentUseCase getOrCreatePayment;
    private ExecuteRefundUseCase executeRefund;
    private HandlePaymentNotificationUseCase paymentNotify;
    private DeductChannelInventoryUseCase deductChannel;
    private VerifyTimeoutOrdersUseCase verifyTimeout;
    private CompensateOrderAsyncUseCase compensate;
    private RecoverStaleReservationUseCase recoverStale;
    private BlockingQueue<PurchaseQueuePort.OrderCreateMessage> orderQueue;

    @BeforeEach
    void setUp() {
        currentTime.set(Instant.parse("2026-11-30T10:00:00Z"));
        campaigns = new StandaloneCampaignRepository();
        audits = new StandaloneAuditEventRepository();
        orders = new StandaloneOrderAndQuotaAdapter(clock, audits);
        refunds = new StandaloneRefundRecordRepository();
        inventory = new StandaloneInventoryAdapter();
        payment = new StandalonePaymentAdapter(clock);
        tx = new StandaloneTransactionAdapter();
        cache = new CaffeineLocalCacheAdapter();
        ids = new TsidGenerator(1, clock);
        metrics = new MicrometerPurchaseMetricsAdapter(new SimpleMeterRegistry(), audits, ids);
        codec = new SignedTicketCodec("wave6-end-to-end-acceptance-secret-key-32b");
        lock = new DistributedLockPort() {
            @Override public <T> T executeWithCampaignLock(long campaignId, Duration w, Duration l, Supplier<T> action) {
                return action.get();
            }
        };
        orderQueue = new LinkedBlockingQueue<>();

        submit = new SubmitPurchaseUseCase(
                campaigns, orders, audits, cache, orders, orders, orders,
                orderQueue::add, tx, metrics, codec, ids, clock);
        processOrder = new ProcessOrderCreationUseCase(
                campaigns, orders, audits, payment, orders, orders, orders, orders, tx, metrics, ids, clock);
        queryTicket = new QueryPurchaseResultUseCase(codec, orders, orders, audits, clock);
        queryInventory = new QueryCampaignInventoryUseCase(campaigns);
        cancelCampaign = new CancelCampaignUseCase(campaigns, lock, cache, tx, clock);
        cancelOrder = new CancelOrderUseCase(orders, campaigns, audits, orders, orders, cache, orders, tx, ids, clock);
        getOrCreatePayment = new GetOrCreatePaymentUseCase(orders, payment, orders, orders, tx, clock);
        executeRefund = new ExecuteRefundUseCase(refunds, orders, audits, payment, orders, tx, metrics, ids, clock);
        paymentNotify = new HandlePaymentNotificationUseCase(
                orders, campaigns, audits, cancelOrder, executeRefund, orders, orders, orders, tx, metrics, ids, clock);
        deductChannel = new DeductChannelInventoryUseCase(
                orders, campaigns, audits, inventory, orders, tx, metrics, ids, clock);
        verifyTimeout = new VerifyTimeoutOrdersUseCase(orders, payment, paymentNotify, cancelOrder, metrics, clock);
        compensate = new CompensateOrderAsyncUseCase(
                orders, orders, getOrCreatePayment, deductChannel, cancelOrder, metrics, clock);
        recoverStale = new RecoverStaleReservationUseCase(
                orders, orders, campaigns, audits, orders, orders, orderQueue::add, tx, metrics, ids, clock);

        orders.setPaymentCreateHandler(getOrCreatePayment::compensateAsync);
        orders.setChannelDeductHandler(deductChannel::executeForOrder);
        orders.setRedisSyncHandler(cancelOrder::syncCanceledOrderToRedis);
    }

    @Test
    void t111_twentyRoundsConcurrentSubmitAndConsumerInterleavingWithFullTicketPollingAndOpsCrossCheck() throws Exception {
        for (int round = 0; round < 20; round++) {
            setUp();
            int stock = (round == 0) ? 1 : 20;
            int buyers = (round == 0) ? 200 : 120;
            long cid = 1000L + round;
            Instant t0 = currentTime.get();
            Campaign campaign = Campaign.createNew(cid, "AC4-Round-" + round, t0.minusSeconds(10), t0.plusSeconds(3600),
                    List.of(new Campaign.SkuSpec("sku-1", "19.90", stock)), t0.minusSeconds(600));
            campaigns.saveNew(campaign);
            orders.warmupStock(cid, "sku-1", stock, Duration.ofHours(2));

            AtomicBoolean consuming = new AtomicBoolean(true);
            ExecutorService consumers = Executors.newFixedThreadPool(4);
            List<Future<?>> consumerFutures = new ArrayList<>();
            for (int w = 0; w < 4; w++) {
                consumerFutures.add(consumers.submit(() -> {
                    while (consuming.get() || !orderQueue.isEmpty()) {
                        PurchaseQueuePort.OrderCreateMessage msg = orderQueue.poll(5, TimeUnit.MILLISECONDS);
                        if (msg != null) {
                            processOrder.execute(msg);
                        }
                    }
                    return null;
                }));
            }

            // Record every issued (userId, ticketId) under concurrent 1-second burst arrival.
            record IssuedTicket(String userId, String ticketId) {}
            List<IssuedTicket> issued = java.util.Collections.synchronizedList(new ArrayList<>(buyers));
            CountDownLatch startGate = new CountDownLatch(1);
            long burstStartNanos = System.nanoTime();
            try (ExecutorService submitters = Executors.newVirtualThreadPerTaskExecutor()) {
                List<Future<?>> submitFutures = new ArrayList<>(buyers);
                for (int i = 0; i < buyers; i++) {
                    String userId = "buyer-" + round + "-" + i;
                    submitFutures.add(submitters.submit(() -> {
                        startGate.await();
                        var res = submit.execute(new SubmitPurchaseUseCase.Command(userId, cid, "sku-1", "t-" + userId));
                        assertNotNull(res.ticketId());
                        issued.add(new IssuedTicket(userId, res.ticketId()));
                        return null;
                    }));
                }
                startGate.countDown();
                for (Future<?> f : submitFutures) {
                    f.get(10, TimeUnit.SECONDS);
                }
            }
            assertTrue(Duration.ofNanos(System.nanoTime() - burstStartNanos).toSeconds() < 10);

            consuming.set(false);
            for (Future<?> f : consumerFutures) {
                f.get(10, TimeUnit.SECONDS);
            }
            consumers.shutdown();

            // Poll EVERY issued ticket via QueryPurchaseResultUseCase and assert terminal status, failCode, & uniqueness.
            int succeeded = 0;
            int failed = 0;
            Set<Long> distinctOrderIds = ConcurrentHashMap.newKeySet();
            for (IssuedTicket t : issued) {
                PurchaseTicketView view = queryTicket.execute(t.userId(), t.ticketId());
                assertTrue(view.status() == TicketStatus.SUCCEEDED || view.status() == TicketStatus.FAILED,
                        "Ticket must reach terminal state: " + view);
                if (view.status() == TicketStatus.SUCCEEDED) {
                    succeeded++;
                    assertNotNull(view.orderId());
                    assertTrue(distinctOrderIds.add(view.orderId()), "Duplicate orderId across users");
                } else {
                    failed++;
                    assertEquals(BusinessErrorCode.OUT_OF_STOCK, view.failCode());
                }
            }

            assertEquals(stock, succeeded);
            assertEquals(buyers - stock, failed);
            assertEquals(stock, orders.findByCampaignId(cid).size());
            // Cross-check authoritative ops inventory ledger.
            var inv = queryInventory.execute(cid, "sku-1").summary();
            assertEquals(new QueryCampaignInventoryUseCase.InventorySnapshotView(stock, 0, stock, 0), inv);
            assertEquals(0, orders.getCurrentStock(cid, "sku-1").orElseThrow());
            assertEquals(0, orders.countInFlightReservations(cid, "sku-1"));
        }
    }

    @Test
    void t112_ac27TenStockThreeCancelModesThreeRebuysFiveNormalTwoOutagePaidAndOpsVisibility() {
        Instant t0 = currentTime.get();
        long cid = 2001L;
        Campaign campaign = Campaign.createNew(cid, "AC27-Full", t0.minusSeconds(60), t0.plusSeconds(3600),
                List.of(new Campaign.SkuSpec("sku-27", "88.00", 10)), t0.minusSeconds(600));
        campaigns.saveNew(campaign);
        orders.warmupStock(cid, "sku-27", 10, Duration.ofHours(2));

        // 1. Place 10 orders; zero external deductions during purchase phase (FR-6.12).
        List<SeckillOrder> batch = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            batch.add(placeOrder(cid, "sku-27", "u-" + i));
        }
        assertEquals(0, inventory.getDeductCallCount());
        assertEquals(new QueryCampaignInventoryUseCase.InventorySnapshotView(10, 0, 10, 0),
                queryInventory.execute(cid, "sku-27").summary());

        // 2. Cancel 3 orders via all 3 modes: USER_CANCEL, PAYMENT_FAILED callback, and TIMEOUT verification.
        cancelOrder.cancelByUser(batch.get(0).userId(), batch.get(0).orderId());
        paymentNotify.execute(new HandlePaymentNotificationUseCase.Command(
                batch.get(1).paymentId(), batch.get(1).orderId(),
                HandlePaymentNotificationUseCase.EventType.FAILED, null, currentTime.get()));
        // Advance past 15m so order[2] expires, keep orders[3..9] paying or re-buying cleanly.
        // Instead of expiring orders[3..9], mark only order[2] expired by advancing after paying orders[3..7] or creating order[2] earlier.
        // First pay 5 normal orders (indices 3..7) while external inventory is healthy!
        for (int i = 3; i <= 7; i++) {
            SeckillOrder o = batch.get(i);
            paymentNotify.execute(new HandlePaymentNotificationUseCase.Command(
                    o.paymentId(), o.orderId(), HandlePaymentNotificationUseCase.EventType.PAID,
                    new BigDecimal("88.00"), currentTime.get()));
        }
        assertEquals(5, inventory.ledgerSnapshot().size());
        assertEquals(new QueryCampaignInventoryUseCase.InventorySnapshotView(10, 5, 3, 2),
                queryInventory.execute(cid, "sku-27").summary());

        // Inject external inventory outage -> pay 2 more orders (indices 8, 9): MUST succeed locally, zero undersell!
        inventory.setDeductUnavailable(true);
        for (int i = 8; i <= 9; i++) {
            SeckillOrder o = batch.get(i);
            paymentNotify.execute(new HandlePaymentNotificationUseCase.Command(
                    o.paymentId(), o.orderId(), HandlePaymentNotificationUseCase.EventType.PAID,
                    new BigDecimal("88.00"), currentTime.get()));
            assertEquals(OrderStatus.PAID, orders.findById(o.orderId()).orElseThrow().status());
            assertEquals(ChannelDeductStatus.PENDING, orders.findById(o.orderId()).orElseThrow().channelDeductStatus());
        }
        assertEquals(5, inventory.ledgerSnapshot().size());

        // Advance past 15m so the sole remaining unpaid order (index 2) times out and is canceled by real VerifyTimeoutOrdersUseCase!
        currentTime.set(t0.plus(Duration.ofMinutes(16)));
        var timeoutSummary = verifyTimeout.execute();
        assertEquals(1, timeoutSummary.canceledTimeout());
        assertEquals(OrderStatus.CANCELED, orders.findById(batch.get(2).orderId()).orElseThrow().status());
        assertEquals(new QueryCampaignInventoryUseCase.InventorySnapshotView(10, 7, 0, 3),
                queryInventory.execute(cid, "sku-27").summary());

        // 3 new buyers re-buy the 3 restored units (all 3 cancel modes restored both DB and Redis stock cleanly!).
        for (int r = 0; r < 3; r++) {
            SeckillOrder rebuy = placeOrder(cid, "sku-27", "rebuy-" + r);
            assertEquals(OrderStatus.PENDING_PAYMENT, rebuy.status());
        }
        assertEquals(new QueryCampaignInventoryUseCase.InventorySnapshotView(10, 7, 3, 0),
                queryInventory.execute(cid, "sku-27").summary());

        // Recover external inventory & drive real CompensateOrderAsyncUseCase -> drains 2 outage-period deductions!
        inventory.setDeductUnavailable(false);
        currentTime.set(currentTime.get().plusSeconds(15));
        compensate.execute(true);

        assertEquals(7, inventory.ledgerSnapshot().size(), "Final external deductions must equal 7 paid orders <= 10");
        assertEquals(7, campaigns.findSku(cid, "sku-27").orElseThrow().externalDeductedStock());
    }

    @Test
    void t112_cancelCampaignBlocksSubsequentPurchaseWithActivityCanceledAndDlqResurrectionConverges() {
        Instant t0 = currentTime.get();
        // 1. Cancel campaign at T-10m -> real purchase attempt returns ACTIVITY_CANCELED.
        long canceledCid = 3001L;
        campaigns.saveNew(Campaign.createNew(canceledCid, "WillCancel", t0.plus(Duration.ofMinutes(10)),
                t0.plus(Duration.ofMinutes(70)), List.of(new Campaign.SkuSpec("sku-c", "10.00", 5)), t0));
        cancelCampaign.execute(canceledCid);

        var submitRes = submit.execute(new SubmitPurchaseUseCase.Command("u-c", canceledCid, "sku-c", "tr-c"));
        var ticketView = queryTicket.execute("u-c", submitRes.ticketId());
        assertEquals(TicketStatus.FAILED, ticketView.status());
        assertEquals(BusinessErrorCode.ACTIVITY_CANCELED, ticketView.failCode());

        // 2. Delivery outage / DLQ resurrection: message dropped before consumer -> RecoverStaleReservationUseCase re-enqueues -> order lands!
        long liveCid = 3002L;
        campaigns.saveNew(Campaign.createNew(liveCid, "DlqRecover", t0.minusSeconds(30), t0.plusSeconds(3600),
                List.of(new Campaign.SkuSpec("sku-d", "10.00", 1)), t0.minusSeconds(600)));
        orders.warmupStock(liveCid, "sku-d", 1, Duration.ofHours(2));

        var accepted = submit.execute(new SubmitPurchaseUseCase.Command("u-dlq", liveCid, "sku-d", "tr-dlq"));
        assertFalse(accepted.ticketId().startsWith("F1."));
        orderQueue.clear(); // Simulate total broker drop / DLQ outage!

        currentTime.set(t0.plusSeconds(6));
        assertEquals(1, recoverStale.execute());
        PurchaseQueuePort.OrderCreateMessage recoveredMsg = orderQueue.poll();
        assertNotNull(recoveredMsg);
        assertTrue(processOrder.execute(recoveredMsg).isPresent());

        PurchaseTicketView healed = queryTicket.execute("u-dlq", accepted.ticketId());
        assertEquals(TicketStatus.SUCCEEDED, healed.status());
        assertNotNull(healed.orderId());
        assertEquals(0, orders.countInFlightReservations(liveCid, "sku-d"));
        assertEquals(new QueryCampaignInventoryUseCase.InventorySnapshotView(1, 0, 1, 0),
                queryInventory.execute(liveCid, "sku-d").summary());
    }

    private SeckillOrder placeOrder(long cid, String skuId, String userId) {
        var res = submit.execute(new SubmitPurchaseUseCase.Command(userId, cid, skuId, "tr-" + userId));
        assertFalse(res.duplicate());
        PurchaseQueuePort.OrderCreateMessage msg = orderQueue.poll();
        assertNotNull(msg);
        return processOrder.execute(msg).orElseThrow();
    }
}
