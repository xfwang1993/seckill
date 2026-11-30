package com.xfwang1993.seckill.infrastructure.standalone;

import com.xfwang1993.seckill.application.campaign.CancelCampaignUseCase;
import com.xfwang1993.seckill.application.campaign.CreateCampaignUseCase;
import com.xfwang1993.seckill.application.campaign.QueryCampaignUseCase;
import com.xfwang1993.seckill.application.campaign.UpdateCampaignUseCase;
import com.xfwang1993.seckill.application.port.DistributedLockPort;
import com.xfwang1993.seckill.application.port.InventorySystemPort;
import com.xfwang1993.seckill.application.port.QuotaReservationPort;
import com.xfwang1993.seckill.application.port.TicketCachePort;
import com.xfwang1993.seckill.application.port.TransactionTemplatePort;
import com.xfwang1993.seckill.application.purchase.QueryPurchaseResultUseCase;
import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.campaign.StockIndicator;
import com.xfwang1993.seckill.domain.order.SeckillOrder;
import com.xfwang1993.seckill.domain.order.SeckillOrderRepository;
import com.xfwang1993.seckill.domain.purchase.PurchaseTicketView;
import com.xfwang1993.seckill.domain.purchase.SignedTicketCodec;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;
import com.xfwang1993.seckill.domain.shared.Money;
import com.xfwang1993.seckill.domain.shared.TsidGenerator;
import com.xfwang1993.seckill.infrastructure.cache.CaffeineLocalCacheAdapter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Convergence verification tests for Wave 3 (T106, T110, T120, T121, T130).
 */
class Wave3CampaignCacheBackpressureTest {

    private final AtomicReference<Instant> currentTime = new AtomicReference<>(Instant.parse("2026-11-30T10:00:00Z"));
    private final Clock clock = new Clock() {
        @Override public ZoneOffset getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(java.time.ZoneId zone) { return this; }
        @Override public Instant instant() { return currentTime.get(); }
    };

    private StandaloneCampaignRepository campaignRepo;
    private StandaloneAuditEventRepository auditRepo;
    private StandaloneInventoryAdapter inventory;
    private DistributedLockPort lock;
    private StandaloneTransactionAdapter tx;
    private CaffeineLocalCacheAdapter cache;
    private TsidGenerator idGen;

    @BeforeEach
    void setUp() {
        currentTime.set(Instant.parse("2026-11-30T10:00:00Z"));
        campaignRepo = new StandaloneCampaignRepository();
        auditRepo = new StandaloneAuditEventRepository();
        inventory = new StandaloneInventoryAdapter();
        lock = new DistributedLockPort() {
            @Override public <T> T executeWithCampaignLock(long campaignId, Duration w, Duration l, Supplier<T> action) {
                return action.get();
            }
        };
        tx = new StandaloneTransactionAdapter();
        cache = new CaffeineLocalCacheAdapter(500, Duration.ofMinutes(30), 2000, Duration.ofMillis(50), 1000, Duration.ofMinutes(5));
        idGen = new TsidGenerator(1, clock);
        inventory.registerSku("sku-a", "Phone A", "199.00");
        inventory.registerSku("sku-b", "Phone B", "299.00");
    }

    @Test
    void t110_updateAndCancelRevalidateBoundariesAtCommitTimeAfterSlowRpc() {
        Instant t0 = currentTime.get();
        Campaign c = Campaign.createNew(100L, "Sale", t0.plusSeconds(305), t0.plusSeconds(900),
                List.of(new Campaign.SkuSpec("sku-a", "99.00", 10)), t0);
        campaignRepo.saveNew(c);

        InventorySystemPort slowInventory = new InventorySystemPort() {
            @Override public Map<String, SkuDisplayInfo> batchGetSkuInfo(Collection<String> skuIds) {
                currentTime.set(t0.plusSeconds(10));
                return inventory.batchGetSkuInfo(skuIds);
            }
            @Override public DeductChannelResult deductChannelInventory(long o, long cId, String s, int q, Instant p) {
                return null;
            }
            @Override public List<ExternalDeductionLedgerItem> queryChannelDeductionLedger(long cId, String s, Instant st, Instant e) {
                return List.of();
            }
        };

        UpdateCampaignUseCase update = new UpdateCampaignUseCase(campaignRepo, slowInventory, lock, cache, tx, clock);
        DomainException crossedOriginal = assertThrows(DomainException.class, () -> update.execute(
                new UpdateCampaignUseCase.Command(100L, "Updated", t0.plusSeconds(600), t0.plusSeconds(1200),
                        List.of(new Campaign.SkuSpec("sku-b", "88.00", 5)))));
        assertEquals(BusinessErrorCode.INVALID_STATE, crossedOriginal.errorCode());
        assertEquals("Sale", campaignRepo.findById(100L).orElseThrow().name());

        currentTime.set(t0);
        Campaign c2 = Campaign.createNew(101L, "Sale2", t0.plusSeconds(1800), t0.plusSeconds(3600),
                List.of(new Campaign.SkuSpec("sku-a", "99.00", 10)), t0);
        campaignRepo.saveNew(c2);
        DomainException crossedNewStart = assertThrows(DomainException.class, () -> update.execute(
                new UpdateCampaignUseCase.Command(101L, "Updated2", t0.plusSeconds(302), t0.plusSeconds(1200),
                        List.of(new Campaign.SkuSpec("sku-b", "88.00", 5)))));
        assertEquals(BusinessErrorCode.INVALID_PARAMETER, crossedNewStart.errorCode());
        assertEquals("Sale2", campaignRepo.findById(101L).orElseThrow().name());

        currentTime.set(t0);
        TransactionTemplatePort delayedTx = new TransactionTemplatePort() {
            @Override public <T> T executeInTransaction(Supplier<T> action) {
                currentTime.set(t0.plusSeconds(10));
                return tx.executeInTransaction(action);
            }
            @Override public void executeInTransactionWithoutResult(Runnable action) {
                tx.executeInTransactionWithoutResult(action);
            }
            @Override public void registerAfterCommit(Runnable callback) {
                tx.registerAfterCommit(callback);
            }
        };
        CancelCampaignUseCase cancel = new CancelCampaignUseCase(campaignRepo, lock, cache, delayedTx, clock);
        DomainException cancelCrossed = assertThrows(DomainException.class, () -> cancel.execute(100L));
        assertEquals(BusinessErrorCode.INVALID_STATE, cancelCrossed.errorCode());
        assertFalse(campaignRepo.findById(100L).orElseThrow().canceled());
    }

    @Test
    void t121_createCampaignIdempotencyReplaysIdenticalRequestAndRejectsMismatchedPayload() throws Exception {
        CreateCampaignUseCase create = new CreateCampaignUseCase(campaignRepo, inventory, tx, idGen, clock);
        Instant start = currentTime.get().plusSeconds(600);
        Instant end = start.plusSeconds(1800);
        var cmd1 = new CreateCampaignUseCase.Command("Promo", start, end,
                List.of(new Campaign.SkuSpec("sku-a", "99.00", 10)), "idem-key-1");

        Campaign first = create.execute(cmd1);
        currentTime.set(start.minusSeconds(60));
        Campaign replay = create.execute(cmd1);
        assertEquals(first.campaignId(), replay.campaignId());
        assertEquals(1, campaignRepo.findAll().size());

        var conflicting = new CreateCampaignUseCase.Command("Promo-Changed", start, end,
                List.of(new Campaign.SkuSpec("sku-a", "99.00", 10)), "idem-key-1");
        DomainException conflict = assertThrows(DomainException.class, () -> create.execute(conflicting));
        assertEquals(BusinessErrorCode.INVALID_STATE, conflict.errorCode());

        currentTime.set(Instant.parse("2026-11-30T10:00:00Z"));
        var concurrentCmd = new CreateCampaignUseCase.Command("Concurrent", start, end,
                List.of(new Campaign.SkuSpec("sku-b", "49.00", 20)), "idem-key-concurrent");
        try (var pool = Executors.newFixedThreadPool(4)) {
            CountDownLatch ready = new CountDownLatch(4);
            CountDownLatch go = new CountDownLatch(1);
            List<Future<Campaign>> futures = new java.util.ArrayList<>();
            for (int i = 0; i < 4; i++) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    go.await(5, TimeUnit.SECONDS);
                    return create.execute(concurrentCmd);
                }));
            }
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            go.countDown();
            long winnerId = futures.getFirst().get(5, TimeUnit.SECONDS).campaignId();
            for (Future<Campaign> f : futures) {
                assertEquals(winnerId, f.get(5, TimeUnit.SECONDS).campaignId());
            }
        }
        assertEquals(2, campaignRepo.findAll().size());
    }

    @Test
    void t106_t130_redisOutageGraceCacheAndRecoveryFreshnessPlusTicketFallbackBulkhead() throws Exception {
        Instant now = currentTime.get();
        Campaign live = Campaign.createNew(200L, "Live", now.minusSeconds(10), now.plusSeconds(3600),
                List.of(new Campaign.SkuSpec("sku-a", "10.00", 5), new Campaign.SkuSpec("sku-b", "20.00", 5)),
                now.minusSeconds(600));
        campaignRepo.saveNew(live);

        AtomicBoolean redisDown = new AtomicBoolean(false);
        AtomicInteger mgetCalls = new AtomicInteger(0);
        AtomicReference<Map<String, Integer>> redisStocks = new AtomicReference<>(Map.of("sku-a", 0, "sku-b", 3));
        QuotaReservationPort flakyRedis = new QuotaReservationPort() {
            @Override public ReserveResult reserveStock(long c, String s, long t, String u, Instant n) { return null; }
            @Override public long rollbackReservation(long c, String s, long t) { return 0; }
            @Override public RestoreResult restoreCanceledStock(long c, String s, long o, int tot) { return null; }
            @Override public void warmupStock(long c, String s, int tot, Duration ttl) { }
            @Override public boolean reconcileStock(long c, String s, int o, int i, int m) { return false; }
            @Override public OptionalInt getCurrentStock(long c, String s) { throw new AssertionError("Should batch MGET"); }
            @Override public Map<String, Integer> getCurrentStocks(long c, Collection<String> skuIds) {
                mgetCalls.incrementAndGet();
                if (redisDown.get()) {
                    throw new RuntimeException("redis-outage");
                }
                return redisStocks.get();
            }
            @Override public void removeReservation(long c, String s, long t) { }
            @Override public List<StaleReservation> findStaleReservations(Instant o) { return List.of(); }
            @Override public int countInFlightReservations(long c, String s) { return 0; }
        };

        QueryCampaignUseCase query = new QueryCampaignUseCase(campaignRepo, cache, flakyRedis, inventory, clock);
        var d1 = query.getCampaignDetail(200L);
        assertEquals(1, mgetCalls.get());
        assertEquals(StockIndicator.SOLD_OUT, d1.skus().get(0).stockStatus());
        assertEquals(StockIndicator.IN_STOCK, d1.skus().get(1).stockStatus());

        Thread.sleep(70);
        redisDown.set(true);
        var d2 = query.getCampaignDetail(200L);
        assertEquals(StockIndicator.SOLD_OUT, d2.skus().get(0).stockStatus());
        assertEquals(StockIndicator.IN_STOCK, d2.skus().get(1).stockStatus());

        redisDown.set(false);
        redisStocks.set(Map.of("sku-a", 4, "sku-b", 0));
        var d3 = query.getCampaignDetail(200L);
        assertEquals(StockIndicator.IN_STOCK, d3.skus().get(0).stockStatus());
        assertEquals(StockIndicator.SOLD_OUT, d3.skus().get(1).stockStatus());

        CountDownLatch inDb = new CountDownLatch(1);
        CountDownLatch releaseDb = new CountDownLatch(1);
        SignedTicketCodec codec = new SignedTicketCodec("wave3-secret-key-32-bytes-minimum!");
        SeckillOrderRepository blockingOrders = (SeckillOrderRepository) Proxy.newProxyInstance(
                SeckillOrderRepository.class.getClassLoader(),
                new Class<?>[]{SeckillOrderRepository.class},
                (proxy, method, args) -> {
                    if ("findByTicketId".equals(method.getName())) {
                        long ticketId = (Long) args[0];
                        inDb.countDown();
                        try { releaseDb.await(5, TimeUnit.SECONDS); } catch (InterruptedException ignored) {}
                        return Optional.of(SeckillOrder.createPending(1L, ticketId, "u1", 200L, "sku-a", Money.parse("10.00", "p"), now));
                    }
                    return Optional.empty();
                });
        TicketCachePort failingTickets = new TicketCachePort() {
            @Override public void putQueued(PurchaseTicketView t, Duration ttl) { }
            @Override public void putTerminal(PurchaseTicketView t, Duration ttl) { }
            @Override public Optional<PurchaseTicketView> find(long ticketId) { throw new RuntimeException("redis-down"); }
            @Override public void delete(long ticketId) { }
        };
        QueryPurchaseResultUseCase ticketQuery = new QueryPurchaseResultUseCase(codec, failingTickets, blockingOrders, auditRepo, clock);
        ticketQuery.setRedisFallbackMaxConcurrent(1);

        try (var pool = Executors.newFixedThreadPool(2)) {
            Future<PurchaseTicketView> f1 = pool.submit(() -> ticketQuery.execute("u1", "555"));
            assertTrue(inDb.await(5, TimeUnit.SECONDS));
            DomainException busy = assertThrows(DomainException.class, () -> ticketQuery.execute("u1", "556"));
            assertEquals(BusinessErrorCode.SYSTEM_BUSY, busy.errorCode());
            releaseDb.countDown();
            assertEquals("555", f1.get(5, TimeUnit.SECONDS).ticketId());
        }
    }

    @Test
    void t130_standalonePrewarmCandidatesExcludesCampaignEndingExactlyAtNow() {
        Instant now = currentTime.get();
        Campaign endingNow = Campaign.createNew(300L, "EndingNow", now.minusSeconds(600), now,
                List.of(new Campaign.SkuSpec("sku-a", "10.00", 5)), now.minusSeconds(1200));
        Campaign stillLive = Campaign.createNew(301L, "StillLive", now.minusSeconds(600), now.plusSeconds(1),
                List.of(new Campaign.SkuSpec("sku-a", "10.00", 5)), now.minusSeconds(1200));
        campaignRepo.saveNew(endingNow);
        campaignRepo.saveNew(stillLive);

        List<Campaign> candidates = campaignRepo.findPrewarmCandidates(now, now.plusSeconds(360));
        assertEquals(List.of(301L), candidates.stream().map(Campaign::campaignId).toList());
    }
}
