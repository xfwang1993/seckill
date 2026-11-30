package com.xfwang1993.seckill.infrastructure.standalone;

import com.xfwang1993.seckill.application.order.CancelOrderUseCase;
import com.xfwang1993.seckill.application.order.DeductChannelInventoryUseCase;
import com.xfwang1993.seckill.application.order.ExecuteRefundUseCase;
import com.xfwang1993.seckill.application.order.HandlePaymentNotificationUseCase;
import com.xfwang1993.seckill.application.order.VerifyTimeoutOrdersUseCase;
import com.xfwang1993.seckill.application.port.InventorySystemPort;
import com.xfwang1993.seckill.application.port.PaymentGatewayPort;
import com.xfwang1993.seckill.application.port.UserRateLimitPort;
import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.order.CancelReason;
import com.xfwang1993.seckill.domain.order.RefundReason;
import com.xfwang1993.seckill.domain.order.RefundRecord;
import com.xfwang1993.seckill.domain.order.SeckillOrder;
import com.xfwang1993.seckill.domain.shared.BusinessKey;
import com.xfwang1993.seckill.domain.shared.Money;
import com.xfwang1993.seckill.domain.shared.TsidGenerator;
import com.xfwang1993.seckill.infrastructure.cache.CaffeineLocalCacheAdapter;
import com.xfwang1993.seckill.infrastructure.observability.BacklogMetricsSampler;
import com.xfwang1993.seckill.infrastructure.observability.MdcBatchSupport;
import com.xfwang1993.seckill.infrastructure.observability.MicrometerPurchaseMetricsAdapter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Default-profile verification suite for Wave 5 observability, AC-17 rate limiting, MDC propagation,
 * and INSUFFICIENT immediate P1 alerting (T114, T115, T122, T135).
 */
class Wave5ObservabilityRateLimitMdcTest {

    @Test
    void t114_backlogSamplerReportsExactCountsAbove200ForAllQueues() {
        Instant t0 = Instant.parse("2026-11-30T10:00:00Z");
        Clock clock = Clock.fixed(t0.plus(Duration.ofMinutes(20)), ZoneOffset.UTC);
        StandaloneAuditEventRepository audits = new StandaloneAuditEventRepository();
        StandaloneOrderAndQuotaAdapter orders = new StandaloneOrderAndQuotaAdapter(clock, audits);
        StandaloneRefundRecordRepository refunds = new StandaloneRefundRecordRepository();
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        TsidGenerator ids = new TsidGenerator(1, clock);
        MicrometerPurchaseMetricsAdapter metrics = new MicrometerPurchaseMetricsAdapter(registry, audits, ids);

        // Create 215 expired pending orders (also pending payment create), 3 pending channel deducts, 2 unsynced cancels, 2 due refunds.
        for (int i = 0; i < 215; i++) {
            orders.insert(SeckillOrder.createPending(
                    ids.nextId(), ids.nextId(), "u-exp-" + i, 10L, "sku-1", Money.parse("10.00", "price"), t0));
        }
        for (int i = 0; i < 3; i++) {
            long oid = ids.nextId();
            orders.insert(SeckillOrder.createPending(
                    oid, ids.nextId(), "u-paid-" + i, 10L, "sku-1", Money.parse("10.00", "price"), t0));
            orders.casTransitionToPaid(oid, "PAY-" + i, t0.plusSeconds(1), t0.plusSeconds(1), new BigDecimal("10.00"), t0.plusSeconds(1));
        }
        for (int i = 0; i < 2; i++) {
            long oid = ids.nextId();
            orders.insert(SeckillOrder.createPending(
                    oid, ids.nextId(), "u-can-" + i, 10L, "sku-1", Money.parse("10.00", "price"), t0));
            orders.casTransitionToCanceled(oid, CancelReason.USER_CANCEL, t0.plusSeconds(2), t0.plusSeconds(2));
            refunds.insertIfAbsent(RefundRecord.createInitial(
                    ids.nextId(), oid, "PAY-RF-" + i, RefundReason.LATE_PAYMENT_AFTER_CANCEL, t0.plusSeconds(3)));
        }

        BacklogMetricsSampler sampler = new BacklogMetricsSampler(orders, refunds, orders, metrics, clock);
        sampler.sampleNow();

        assertEquals(215.0, registry.get("seckill.backlog.tasks").tag("queue", "timeout_verify").gauge().value());
        assertEquals(215.0, registry.get("seckill.backlog.tasks").tag("queue", "payment_create").gauge().value());
        assertEquals(3.0, registry.get("seckill.backlog.tasks").tag("queue", "channel_deduct").gauge().value());
        assertEquals(2.0, registry.get("seckill.backlog.tasks").tag("queue", "redis_sync").gauge().value());
        assertEquals(2.0, registry.get("seckill.backlog.tasks").tag("queue", "refund").gauge().value());
        assertNotNull(registry.find("seckill.backlog.tasks").tag("queue", "payment_notify").gauge());
    }

    @Test
    void t115_slidingWindowHandlesOutOfOrderTimestampsAndMeetsAc17Thresholds() {
        Instant base = Instant.parse("2026-11-30T10:00:00Z");
        AtomicReference<Instant> nowRef = new AtomicReference<>(base);
        Clock clock = new Clock() {
            @Override public ZoneOffset getZone() { return ZoneOffset.UTC; }
            @Override public Clock withZone(java.time.ZoneId zone) { return this; }
            @Override public Instant instant() { return nowRef.get(); }
        };
        StandaloneOrderAndQuotaAdapter limiter = new StandaloneOrderAndQuotaAdapter(clock, new StandaloneAuditEventRepository());

        // 1) AC-17 burst: 20 req/s over 5 seconds (100 reqs, excess = 75): >= 99% of excess blocked; holdFlag=false writes no bk.
        //    Pass deliberately skewed caller timestamps (+30s / -45s) to prove authoritative clock governs (T115).
        int blocked = 0;
        for (int i = 0; i < 100; i++) {
            Instant ts = base.plusMillis(i * 50L);
            nowRef.set(ts);
            Instant skewedCallerTs = (i % 2 == 0) ? ts.plusSeconds(30) : ts.minusSeconds(45);
            BusinessKey key = new BusinessKey("burst-u", 1L, "sku-" + i);
            var res = limiter.checkRateLimitAndDedup(key, 0L, false, skewedCallerTs);
            if (res.outcome() == UserRateLimitPort.Outcome.RATE_LIMITED) {
                blocked++;
            }
            assertTrue(limiter.findBusinessKeyValue(key).isEmpty());
        }
        assertTrue(blocked >= 75, "Expected >=75 blocked out of 100 at 20 req/s, got " + blocked);

        // 2) AC-17 steady: 3 req/s over 10 seconds (30 reqs): 0% false positives (<= 0.1%).
        int falsePositives = 0;
        for (int i = 0; i < 30; i++) {
            Instant ts = base.plusSeconds(20).plusMillis(i * 334L);
            nowRef.set(ts);
            BusinessKey key = new BusinessKey("steady-u", 1L, "sku-" + i);
            if (limiter.checkRateLimitAndDedup(key, 0L, false, ts).outcome() == UserRateLimitPort.Outcome.RATE_LIMITED) {
                falsePositives++;
            }
        }
        assertEquals(0, falsePositives);

        // 3) Out-of-order delayed request timestamps still prune old entries accurately.
        BusinessKey oooKey = new BusinessKey("ooo-u", 1L, "sku-1");
        nowRef.set(base.plusSeconds(40).plusMillis(200));
        assertEquals(UserRateLimitPort.Outcome.PASSED_NO_HOLD,
                limiter.checkRateLimitAndDedup(oooKey, 0L, false, nowRef.get()).outcome());
        nowRef.set(base.plusSeconds(40).plusMillis(50));
        assertEquals(UserRateLimitPort.Outcome.PASSED_NO_HOLD,
                limiter.checkRateLimitAndDedup(oooKey, 0L, false, nowRef.get()).outcome());
        nowRef.set(base.plusSeconds(40).plusMillis(1100));
        assertEquals(UserRateLimitPort.Outcome.PASSED_NO_HOLD,
                limiter.checkRateLimitAndDedup(oooKey, 0L, false, nowRef.get()).outcome());
    }

    @Test
    void t122_verifyTimeoutUsesInjectedTaskContextPropagatorForEveryVirtualWorker() {
        Instant t0 = Instant.parse("2026-11-30T10:00:00Z");
        Clock clock = Clock.fixed(t0.plus(Duration.ofMinutes(20)), ZoneOffset.UTC);
        StandaloneCampaignRepository campaigns = new StandaloneCampaignRepository();
        StandaloneAuditEventRepository audits = new StandaloneAuditEventRepository();
        StandaloneOrderAndQuotaAdapter orders = new StandaloneOrderAndQuotaAdapter(clock, audits);
        StandaloneRefundRecordRepository refunds = new StandaloneRefundRecordRepository();
        StandaloneTransactionAdapter tx = new StandaloneTransactionAdapter();
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        TsidGenerator ids = new TsidGenerator(1, clock);
        MicrometerPurchaseMetricsAdapter metrics = new MicrometerPurchaseMetricsAdapter(registry, audits, ids);

        campaigns.saveNew(Campaign.createNew(99L, "Propagator-Test", t0.minusSeconds(60), t0.plusSeconds(3600),
                List.of(new Campaign.SkuSpec("sku-1", "10.00", 5)), t0.minusSeconds(600)));
        assertTrue(campaigns.deductOneStock(99L, "sku-1"));
        long oid = ids.nextId();
        orders.insert(SeckillOrder.createPending(oid, ids.nextId(), "u1", 99L, "sku-1", Money.parse("10.00", "price"), t0));
        orders.markPaymentCreated(oid, "PAY-MDC", t0, t0.plus(Duration.ofMinutes(15)), t0);

        ThreadLocal<String> simulatedMdc = new ThreadLocal<>();
        AtomicReference<String> workerSeenContext = new AtomicReference<>();
        com.xfwang1993.seckill.application.port.TaskContextPropagator propagator = new com.xfwang1993.seckill.application.port.TaskContextPropagator() {
            @Override
            public <T> java.util.function.Supplier<T> wrap(java.util.function.Supplier<T> task) {
                String captured = simulatedMdc.get();
                return () -> {
                    String prev = simulatedMdc.get();
                    simulatedMdc.set(captured);
                    try {
                        return task.get();
                    } finally {
                        if (prev == null) simulatedMdc.remove(); else simulatedMdc.set(prev);
                    }
                };
            }
        };

        PaymentGatewayPort capturingGateway = new PaymentGatewayPort() {
            @Override public CreatePaymentResult createPayment(long o, String u, String s, int q) { return null; }
            @Override public PaymentStatusSnapshot queryPaymentStatus(String paymentId) {
                workerSeenContext.set(simulatedMdc.get());
                return new PaymentStatusSnapshot(paymentId, oid, RemotePaymentStatus.UNPAID, null, null);
            }
            @Override public RefundGatewayResult refund(String p, long o, String r) { return null; }
            @Override public List<PaymentReconciliationRecord> queryPaymentReconciliationRecords(Instant s, Instant e) { return List.of(); }
        };

        var cache = new CaffeineLocalCacheAdapter();
        var cancelUc = new CancelOrderUseCase(orders, campaigns, audits, orders, orders, cache, orders, tx, ids, clock);
        var refundUc = new ExecuteRefundUseCase(refunds, orders, audits, capturingGateway, orders, tx, metrics, ids, clock);
        var notifyUc = new HandlePaymentNotificationUseCase(
                orders, campaigns, audits, cancelUc, refundUc, orders, orders, orders, tx, metrics, ids, clock);
        var verifyUc = new VerifyTimeoutOrdersUseCase(
                orders, capturingGateway, notifyUc, cancelUc, metrics, propagator, clock);

        simulatedMdc.set("timeout-verify-batch-42");
        try {
            verifyUc.execute();
        } finally {
            simulatedMdc.remove();
        }
        assertEquals("timeout-verify-batch-42", workerSeenContext.get());
        assertNull(simulatedMdc.get());
    }

    @Test
    void t135_deductInsufficientEmitsImmediateP1AlertWithoutWaiting60Seconds() {
        Instant t0 = Instant.parse("2026-11-30T10:00:00Z");
        Clock clock = Clock.fixed(t0.plusSeconds(1), ZoneOffset.UTC);
        StandaloneCampaignRepository campaigns = new StandaloneCampaignRepository();
        StandaloneAuditEventRepository audits = new StandaloneAuditEventRepository();
        StandaloneOrderAndQuotaAdapter orders = new StandaloneOrderAndQuotaAdapter(clock, audits);
        StandaloneTransactionAdapter tx = new StandaloneTransactionAdapter();
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        TsidGenerator ids = new TsidGenerator(1, clock);
        MicrometerPurchaseMetricsAdapter metrics = new MicrometerPurchaseMetricsAdapter(registry, audits, ids);

        campaigns.saveNew(Campaign.createNew(88L, "Insuff-Test", t0.minusSeconds(60), t0.plusSeconds(3600),
                List.of(new Campaign.SkuSpec("sku-1", "10.00", 5)), t0.minusSeconds(600)));
        long oid = ids.nextId();
        orders.insert(SeckillOrder.createPending(oid, ids.nextId(), "u1", 88L, "sku-1", Money.parse("10.00", "price"), t0));
        orders.casTransitionToPaid(oid, "PAY-88", t0, t0, new BigDecimal("10.00"), t0);

        InventorySystemPort insufficientInv = new InventorySystemPort() {
            @Override public Map<String, SkuDisplayInfo> batchGetSkuInfo(Collection<String> skuIds) { return Map.of(); }
            @Override public DeductChannelResult deductChannelInventory(long o, long c, String s, int q, Instant p) {
                return new DeductChannelResult(DeductStatus.INSUFFICIENT, null, "channel_stock_empty");
            }
            @Override public List<ExternalDeductionLedgerItem> queryChannelDeductionLedger(long c, String s, Instant st, Instant e) {
                return List.of();
            }
        };

        DeductChannelInventoryUseCase deductUc = new DeductChannelInventoryUseCase(
                orders, campaigns, audits, insufficientInv, orders, tx, metrics, ids, clock);
        assertFalse(deductUc.executeForOrder(oid));

        double p1Count = registry.get("seckill.reconciliation.diff")
                .tag("domain", "external_inventory")
                .tag("diff_type", "I1_MISSING_EXTERNAL_DEDUCT")
                .tag("severity", "P1")
                .counter().count();
        assertEquals(1.0, p1Count, "INSUFFICIENT must trigger immediate P1 alert without waiting 60s");
    }
}
