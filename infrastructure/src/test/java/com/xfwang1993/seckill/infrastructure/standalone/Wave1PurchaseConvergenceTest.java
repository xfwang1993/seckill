package com.xfwang1993.seckill.infrastructure.standalone;

import com.xfwang1993.seckill.application.order.CancelOrderUseCase;
import com.xfwang1993.seckill.application.port.PurchaseQueuePort;
import com.xfwang1993.seckill.application.port.QuotaReservationPort;
import com.xfwang1993.seckill.application.purchase.ProcessOrderCreationUseCase;
import com.xfwang1993.seckill.application.purchase.QueryPurchaseResultUseCase;
import com.xfwang1993.seckill.application.purchase.RecoverStaleReservationUseCase;
import com.xfwang1993.seckill.application.purchase.SubmitPurchaseUseCase;
import com.xfwang1993.seckill.domain.audit.AuditEvent;
import com.xfwang1993.seckill.domain.audit.AuditEventType;
import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.campaign.CampaignSku;
import com.xfwang1993.seckill.domain.order.CancelReason;
import com.xfwang1993.seckill.domain.order.OrderStatus;
import com.xfwang1993.seckill.domain.order.SeckillOrder;
import com.xfwang1993.seckill.domain.purchase.PurchaseTicketView;
import com.xfwang1993.seckill.domain.purchase.SignedTicketCodec;
import com.xfwang1993.seckill.domain.purchase.TicketStatus;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.BusinessKey;
import com.xfwang1993.seckill.domain.shared.DomainException;
import com.xfwang1993.seckill.domain.shared.TsidGenerator;
import com.xfwang1993.seckill.infrastructure.cache.CaffeineLocalCacheAdapter;
import com.xfwang1993.seckill.infrastructure.observability.MicrometerPurchaseMetricsAdapter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Deterministic standalone verification suite for Wave 1 convergence tasks:
 * T091, T092, T093, T094, T095, T096, T124, T125, T129.
 */
class Wave1PurchaseConvergenceTest {

    private static final class MutableClock extends Clock {
        private volatile Instant now = Instant.parse("2026-11-29T12:00:00Z");
        void advance(Duration d) { now = now.plus(d); }
        void set(Instant t) { now = t; }
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return Clock.fixed(now, zone); }
        @Override public Instant instant() { return now; }
    }

    private MutableClock clock;
    private TsidGenerator ids;
    private StandaloneCampaignRepository campaigns;
    private StandaloneAuditEventRepository audits;
    private StandaloneOrderAndQuotaAdapter store;
    private StandalonePaymentAdapter payment;
    private StandaloneTransactionAdapter tx;
    private CaffeineLocalCacheAdapter cache;
    private MicrometerPurchaseMetricsAdapter metrics;
    private SignedTicketCodec codec;
    private Queue<PurchaseQueuePort.OrderCreateMessage> queue;
    private SubmitPurchaseUseCase submit;
    private ProcessOrderCreationUseCase create;
    private QueryPurchaseResultUseCase query;
    private RecoverStaleReservationUseCase recover;
    private CancelOrderUseCase cancel;

    @BeforeEach
    void setUp() {
        clock = new MutableClock();
        ids = new TsidGenerator(1, clock);
        campaigns = new StandaloneCampaignRepository();
        audits = new StandaloneAuditEventRepository();
        store = new StandaloneOrderAndQuotaAdapter(clock, audits);
        payment = new StandalonePaymentAdapter(clock);
        tx = new StandaloneTransactionAdapter();
        cache = new CaffeineLocalCacheAdapter();
        metrics = new MicrometerPurchaseMetricsAdapter(new SimpleMeterRegistry(), audits, ids);
        codec = new SignedTicketCodec("wave1-test-secret");
        queue = new ConcurrentLinkedQueue<>();
        store.setOrderCreateHandler(queue::add);
        submit = new SubmitPurchaseUseCase(campaigns, store, audits, cache, store, store, store, store, tx, metrics, codec, ids, clock);
        create = new ProcessOrderCreationUseCase(campaigns, store, audits, payment, store, store, store, store, tx, metrics, ids, clock);
        query = new QueryPurchaseResultUseCase(codec, store, store, audits, clock);
        recover = new RecoverStaleReservationUseCase(store, store, campaigns, audits, store, store, store, tx, metrics, ids, clock);
        cancel = new CancelOrderUseCase(store, campaigns, audits, store, store, cache, store, tx, ids, clock);
    }

    private long createLiveCampaign(String skuId, int stock) {
        long cid = ids.nextId();
        Instant now = clock.instant();
        Campaign c = Campaign.createNew(cid, "Flash", now.minusSeconds(10), now.plusSeconds(600),
                List.of(new Campaign.SkuSpec(skuId, "19.90", stock)), now.minusSeconds(600));
        campaigns.saveNew(c);
        store.warmupStock(cid, skuId, stock, Duration.ofHours(25));
        return cid;
    }

    @Test
    void t091DuplicateDuringInFlightSellOutNeverReturnsUnqueryableNumericTicket() throws Exception {
        long cid = createLiveCampaign("sku-1", 1);
        CountDownLatch enteredReserve = new CountDownLatch(1);
        CountDownLatch allowReserve = new CountDownLatch(1);

        // First buyer enters reserveStock while stock is drained by another user before reserve executes.
        QuotaReservationPort gatedQuota = new QuotaReservationPort() {
            @Override public ReserveResult reserveStock(long c, String s, long tid, String u, Instant now) {
                if ("buyer-a".equals(u)) {
                    enteredReserve.countDown();
                    try { allowReserve.await(5, TimeUnit.SECONDS); } catch (InterruptedException ignored) {}
                }
                return store.reserveStock(c, s, tid, u, now);
            }
            @Override public long rollbackReservation(long c, String s, long t) { return store.rollbackReservation(c, s, t); }
            @Override public RestoreResult restoreCanceledStock(long c, String s, long o, int tot) { return store.restoreCanceledStock(c, s, o, tot); }
            @Override public void warmupStock(long c, String s, int tot, Duration ttl) { store.warmupStock(c, s, tot, ttl); }
            @Override public boolean reconcileStock(long c, String s, int os, int oif, int mr) { return store.reconcileStock(c, s, os, oif, mr); }
            @Override public java.util.OptionalInt getCurrentStock(long c, String s) { return store.getCurrentStock(c, s); }
            @Override public void removeReservation(long c, String s, long t) { store.removeReservation(c, s, t); }
            @Override public List<StaleReservation> findStaleReservations(Instant olderThan) { return store.findStaleReservations(olderThan); }
            @Override public int countInFlightReservations(long c, String s) { return store.countInFlightReservations(c, s); }
        };

        SubmitPurchaseUseCase gatedSubmit = new SubmitPurchaseUseCase(
                campaigns, store, audits, cache, store, gatedQuota, store, store, tx, metrics, codec, ids, clock);

        CompletableFuture<SubmitPurchaseUseCase.Result> req1 = CompletableFuture.supplyAsync(
                () -> gatedSubmit.execute(new SubmitPurchaseUseCase.Command("buyer-a", cid, "sku-1", "t1")));
        assertTrue(enteredReserve.await(5, TimeUnit.SECONDS));

        // Another user buys the only unit while buyer-a is INFLIGHT.
        SubmitPurchaseUseCase.Result winner = submit.execute(new SubmitPurchaseUseCase.Command("buyer-win", cid, "sku-1", "tw"));
        assertFalse(winner.duplicate());
        create.execute(queue.remove()).orElseThrow();

        // Concurrent duplicate from buyer-a arrives while req1 holds INFLIGHT.
        CompletableFuture<SubmitPurchaseUseCase.Result> req2 = CompletableFuture.supplyAsync(
                () -> submit.execute(new SubmitPurchaseUseCase.Command("buyer-a", cid, "sku-1", "t2")));
        Thread.sleep(30);
        allowReserve.countDown();

        SubmitPurchaseUseCase.Result r1 = req1.get(5, TimeUnit.SECONDS);
        SubmitPurchaseUseCase.Result r2 = req2.get(5, TimeUnit.SECONDS);

        PurchaseTicketView q1 = query.execute("buyer-a", r1.ticketId());
        PurchaseTicketView q2 = query.execute("buyer-a", r2.ticketId());
        assertEquals(TicketStatus.FAILED, q1.status());
        assertEquals(BusinessErrorCode.OUT_OF_STOCK, q1.failCode());
        assertEquals(TicketStatus.FAILED, q2.status());
        assertEquals(BusinessErrorCode.OUT_OF_STOCK, q2.failCode());
    }

    @Test
    void t092AmbiguousMqAckFencesLateConsumerAndKeepsDbAndRedisStockConsistent() {
        long cid = createLiveCampaign("sku-1", 1);
        Queue<PurchaseQueuePort.OrderCreateMessage> delayedBroker = new ConcurrentLinkedQueue<>();
        PurchaseQueuePort ambiguousQueue = msg -> {
            delayedBroker.add(msg); // Broker persisted message, then ACK lost!
            throw new PurchaseQueuePort.PublishException(true, "broker ack timeout");
        };
        SubmitPurchaseUseCase ambiguousSubmit = new SubmitPurchaseUseCase(
                campaigns, store, audits, cache, store, store, store, ambiguousQueue, tx, metrics, codec, ids, clock);

        DomainException ex = assertThrows(DomainException.class,
                () -> ambiguousSubmit.execute(new SubmitPurchaseUseCase.Command("buyer-a", cid, "sku-1", "t1")));
        assertEquals(BusinessErrorCode.SYSTEM_BUSY, ex.errorCode());
        assertEquals(1, delayedBroker.size());

        // Late consumer receives the ambiguously-acked message: MUST NOT create an order!
        PurchaseQueuePort.OrderCreateMessage lateMsg = delayedBroker.remove();
        assertTrue(create.execute(lateMsg).isEmpty());

        assertTrue(store.findByTicketId(lateMsg.ticketId()).isEmpty());
        assertEquals(1, campaigns.findSku(cid, "sku-1").orElseThrow().remainingStock());
        assertEquals(1, store.getCurrentStock(cid, "sku-1").orElseThrow());
        // Unreturned aborted ticket is not exposed as a valid ticket.
        DomainException notFound = assertThrows(DomainException.class,
                () -> query.execute("buyer-a", Long.toString(lateMsg.ticketId())));
        assertEquals(BusinessErrorCode.TICKET_NOT_FOUND, notFound.errorCode());
    }

    @Test
    void t093RecoveryPreservesDuplicateTicketSucceededBeforeAfterAndPostCacheExpiry() {
        long cid = createLiveCampaign("sku-1", 2);
        SubmitPurchaseUseCase.Result first = submit.execute(new SubmitPurchaseUseCase.Command("buyer-a", cid, "sku-1", "t1"));
        SeckillOrder original = create.execute(queue.remove()).orElseThrow();

        // Simulate duplicate ticket linked via DUPLICATE_TICKET with leftover stale reservation after campaign end.
        long dupTicket = ids.nextId();
        audits.saveIgnore(new AuditEvent(ids.nextId(), cid, "sku-1", original.orderId(), "buyer-a",
                AuditEventType.DUPLICATE_TICKET, 0, Long.toString(dupTicket), Long.toString(original.ticketId()),
                "ORDER_CREATE_CONSUMER", clock.instant()));
        store.putRawReservationForTest(new QuotaReservationPort.StaleReservation(cid, "sku-1", dupTicket, "buyer-a", clock.instant()));

        // Before recovery: SUCCEEDED.
        assertEquals(TicketStatus.SUCCEEDED, query.execute("buyer-a", Long.toString(dupTicket)).status());

        // Advance past campaign end and run recovery.
        clock.advance(Duration.ofMinutes(20));
        assertEquals(1, recover.execute());

        // After recovery (cached in Redis): MUST remain SUCCEEDED!
        PurchaseTicketView afterRecovery = query.execute("buyer-a", Long.toString(dupTicket));
        assertEquals(TicketStatus.SUCCEEDED, afterRecovery.status());
        assertEquals(original.orderId(), afterRecovery.orderId());

        // After ticket cache expires: MUST remain SUCCEEDED!
        store.clearTicketCacheForTest();
        PurchaseTicketView afterExpiry = query.execute("buyer-a", Long.toString(dupTicket));
        assertEquals(TicketStatus.SUCCEEDED, afterExpiry.status());
        assertEquals(original.orderId(), afterExpiry.orderId());
    }

    @Test
    void t094ColdRecoveryRebuildsBkSoldOutReturnsOriginalAndCanceledCanRepurchase() {
        long cid = createLiveCampaign("sku-1", 1);
        SubmitPurchaseUseCase.Result first = submit.execute(new SubmitPurchaseUseCase.Command("buyer-a", cid, "sku-1", "t1"));
        SeckillOrder order = create.execute(queue.remove()).orElseThrow();

        // Simulate Redis cold restart (both stock and bk lost) while SKU is sold out (remaining=0).
        store.clearHotRedisForTest();
        cache.evictStockIndicator(cid, "sku-1");

        SubmitPurchaseUseCase.Result retrySoldOut = submit.execute(new SubmitPurchaseUseCase.Command("buyer-a", cid, "sku-1", "t2"));
        assertTrue(retrySoldOut.duplicate());
        assertEquals(first.ticketId(), retrySoldOut.ticketId());
        assertEquals(order.orderId(), retrySoldOut.orderId());

        // Simulate stale bk left over after order canceled (e.g. redis_synced=0): canceled buyer must be able to re-purchase!
        store.setRedisUnavailable(true);
        cancel.executeCancelCas(order.orderId(), CancelReason.USER_CANCEL);
        store.setRedisUnavailable(false);
        // Stock restored in DB; manually simulate stale PENDING_PAYMENT bk still present in Redis while stock=1.
        store.setRawRedisStockForTest(cid, "sku-1", 1);
        store.markPendingPayment(new BusinessKey("buyer-a", cid, "sku-1"), order.ticketId(), order.orderId(), order.paymentId());
        cache.evictStockIndicator(cid, "sku-1");

        SubmitPurchaseUseCase.Result repurchase = submit.execute(new SubmitPurchaseUseCase.Command("buyer-a", cid, "sku-1", "t3"));
        assertFalse(repurchase.duplicate());
        SeckillOrder secondOrder = create.execute(queue.remove()).orElseThrow();
        assertNotEquals(order.orderId(), secondOrder.orderId());
        assertEquals(OrderStatus.PENDING_PAYMENT, secondOrder.status());
    }

    @Test
    void t095SpecialCharIdentifiersStayCompletelyIsolated() {
        long cid1 = createLiveCampaign("s1}:2:s2", 2);
        long cid2 = createLiveCampaign("s2", 2);

        SubmitPurchaseUseCase.Result r1 = submit.execute(new SubmitPurchaseUseCase.Command("u1", cid1, "s1}:2:s2", "t1"));
        SeckillOrder o1 = create.execute(queue.remove()).orElseThrow();

        SubmitPurchaseUseCase.Result r2 = submit.execute(new SubmitPurchaseUseCase.Command("u1}:1:s1", cid2, "s2", "t2"));
        assertFalse(r2.duplicate());
        SeckillOrder o2 = create.execute(queue.remove()).orElseThrow();

        assertNotEquals(o1.orderId(), o2.orderId());
        assertEquals("u1", o1.userId());
        assertEquals("u1}:1:s1", o2.userId());
    }

    @Test
    void t096EndTimeCrossedDuringRowLockWaitRejectsWithActivityEnded() {
        long cid = createLiveCampaign("sku-1", 2);
        Campaign c = campaigns.findById(cid).orElseThrow();
        // Set clock 1ms before endTime so pre-lock check passes, then advance across endTime inside deductOneStock!
        clock.set(c.endTime().minusMillis(1));
        SubmitPurchaseUseCase.Result accepted = submit.execute(new SubmitPurchaseUseCase.Command("buyer-a", cid, "sku-1", "t1"));
        PurchaseQueuePort.OrderCreateMessage msg = queue.remove();

        StandaloneCampaignRepository delayedLockRepo = campaigns;
        com.xfwang1993.seckill.domain.campaign.CampaignRepository lockCrossingRepo =
                (com.xfwang1993.seckill.domain.campaign.CampaignRepository) java.lang.reflect.Proxy.newProxyInstance(
                        getClass().getClassLoader(),
                        new Class<?>[]{com.xfwang1993.seckill.domain.campaign.CampaignRepository.class},
                        (proxy, method, args) -> {
                            Object res = method.invoke(delayedLockRepo, args);
                            if ("deductOneStock".equals(method.getName())) {
                                // Simulate waiting for connection/row lock across campaign endTime!
                                clock.set(c.endTime());
                            }
                            return res;
                        });
        ProcessOrderCreationUseCase lockedCreate = new ProcessOrderCreationUseCase(
                lockCrossingRepo, store, audits, payment, store, store, store, store, tx, metrics, ids, clock);

        assertTrue(lockedCreate.execute(msg).isEmpty());
        assertEquals(2, campaigns.findSku(cid, "sku-1").orElseThrow().remainingStock());
        PurchaseTicketView view = query.execute("buyer-a", accepted.ticketId());
        assertEquals(TicketStatus.FAILED, view.status());
        assertEquals(BusinessErrorCode.ACTIVITY_ENDED, view.failCode());
        // Verify timestamp consistency before and after cache clear (T093).
        store.clearTicketCacheForTest();
        PurchaseTicketView persistedView = query.execute("buyer-a", accepted.ticketId());
        assertEquals(view.createdAt(), persistedView.createdAt());
        assertEquals(view.finalizedAt(), persistedView.finalizedAt());
    }

    @Test
    void t124RestoreAndRollbackDoNotCreatePhantomStockKeyWhenMissing() {
        long cid = createLiveCampaign("sku-1", 5);
        store.clearHotRedisForTest();

        QuotaReservationPort.RestoreResult restored = store.restoreCanceledStock(cid, "sku-1", 1001L, 5);
        assertTrue(restored.restored());
        assertEquals(-1, restored.stockAfter());
        assertTrue(store.getCurrentStock(cid, "sku-1").isEmpty());

        store.putRawReservationForTest(new QuotaReservationPort.StaleReservation(cid, "sku-1", 2002L, "buyer-a", clock.instant()));
        assertEquals(0L, store.rollbackReservation(cid, "sku-1", 2002L));
        assertTrue(store.getCurrentStock(cid, "sku-1").isEmpty());
    }

    @Test
    void t129TicketCacheEnforcesBidirectionalTerminalMonotonicity() {
        PurchaseTicketView failed = PurchaseTicketView.failed("777", "buyer-a", 1L, "sku-1",
                BusinessErrorCode.ACTIVITY_ENDED, "ended", clock.instant(), clock.instant());
        PurchaseTicketView succeeded = PurchaseTicketView.succeeded(777L, "buyer-a", 1L, "sku-1",
                99L, "pay-1", OrderStatus.PENDING_PAYMENT, clock.instant(), clock.instant());
        store.putTerminal(failed, Duration.ofMinutes(10));
        store.putTerminal(succeeded, Duration.ofMinutes(10));
        assertEquals(TicketStatus.FAILED, store.find(777L).orElseThrow().status());

        PurchaseTicketView paid = PurchaseTicketView.succeeded(888L, "buyer-a", 1L, "sku-1",
                100L, "pay-2", OrderStatus.PAID, clock.instant(), clock.instant());
        PurchaseTicketView canceled = PurchaseTicketView.succeeded(888L, "buyer-a", 1L, "sku-1",
                100L, "pay-2", OrderStatus.CANCELED, clock.instant(), clock.instant());
        store.putTerminal(paid, Duration.ofMinutes(10));
        store.putTerminal(canceled, Duration.ofMinutes(10));
        assertEquals(OrderStatus.PAID, store.find(888L).orElseThrow().orderStatus());
    }
}
