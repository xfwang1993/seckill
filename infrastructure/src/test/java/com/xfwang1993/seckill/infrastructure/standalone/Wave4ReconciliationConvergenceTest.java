package com.xfwang1993.seckill.infrastructure.standalone;

import com.xfwang1993.seckill.application.order.CancelOrderUseCase;
import com.xfwang1993.seckill.application.order.DeductChannelInventoryUseCase;
import com.xfwang1993.seckill.application.order.ExecuteRefundUseCase;
import com.xfwang1993.seckill.application.order.GetOrCreatePaymentUseCase;
import com.xfwang1993.seckill.application.order.HandlePaymentNotificationUseCase;
import com.xfwang1993.seckill.application.port.OrderAsyncEventPort;
import com.xfwang1993.seckill.application.reconciliation.CompensateOrderAsyncUseCase;
import com.xfwang1993.seckill.application.reconciliation.ReconcileExternalInventoryUseCase;
import com.xfwang1993.seckill.application.reconciliation.ReconcileInternalInventoryUseCase;
import com.xfwang1993.seckill.application.reconciliation.ReconcilePaymentUseCase;
import com.xfwang1993.seckill.domain.audit.AuditEvent;
import com.xfwang1993.seckill.domain.audit.AuditEventType;
import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.order.CancelReason;
import com.xfwang1993.seckill.domain.order.ChannelDeductStatus;
import com.xfwang1993.seckill.domain.order.OrderStatus;
import com.xfwang1993.seckill.domain.order.PaymentSyncState;
import com.xfwang1993.seckill.domain.order.RefundReason;
import com.xfwang1993.seckill.domain.order.RefundRecord;
import com.xfwang1993.seckill.domain.order.RefundStatus;
import com.xfwang1993.seckill.domain.order.SeckillOrder;
import com.xfwang1993.seckill.domain.order.SeckillOrderRepository;
import com.xfwang1993.seckill.domain.reconciliation.DiffSeverity;
import com.xfwang1993.seckill.domain.reconciliation.DiffType;
import com.xfwang1993.seckill.domain.reconciliation.ReconciliationDiff;
import com.xfwang1993.seckill.domain.reconciliation.ResolutionStatus;
import com.xfwang1993.seckill.domain.shared.Money;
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
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Convergence verification suite for Wave 4 (T101, T102, T103, T104, T107, T108, T118, T131).
 */
class Wave4ReconciliationConvergenceTest {

    private final AtomicReference<Instant> currentTime = new AtomicReference<>(Instant.parse("2026-11-30T10:00:00Z"));
    private final Clock clock = new Clock() {
        @Override public ZoneOffset getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(java.time.ZoneId zone) { return this; }
        @Override public Instant instant() { return currentTime.get(); }
    };

    private StandaloneCampaignRepository campaigns;
    private StandaloneAuditEventRepository audits;
    private StandaloneOrderAndQuotaAdapter ordersAndQuota;
    private StandaloneRefundRecordRepository refunds;
    private StandaloneReconciliationRepository reconciliations;
    private StandaloneInventoryAdapter inventory;
    private StandalonePaymentAdapter payment;
    private StandaloneTransactionAdapter tx;
    private SimpleMeterRegistry meterRegistry;
    private MicrometerPurchaseMetricsAdapter metrics;
    private TsidGenerator ids;

    private ExecuteRefundUseCase executeRefund;
    private GetOrCreatePaymentUseCase getOrCreatePayment;
    private DeductChannelInventoryUseCase deductChannel;
    private CancelOrderUseCase cancelOrder;
    private HandlePaymentNotificationUseCase paymentNotify;
    private ReconcileInternalInventoryUseCase reconcileInternal;
    private ReconcilePaymentUseCase reconcilePayment;
    private ReconcileExternalInventoryUseCase reconcileExternal;

    @BeforeEach
    void setUp() {
        currentTime.set(Instant.parse("2026-11-30T10:00:00Z"));
        campaigns = new StandaloneCampaignRepository();
        audits = new StandaloneAuditEventRepository();
        ordersAndQuota = new StandaloneOrderAndQuotaAdapter(clock, audits);
        refunds = new StandaloneRefundRecordRepository();
        reconciliations = new StandaloneReconciliationRepository();
        inventory = new StandaloneInventoryAdapter();
        payment = new StandalonePaymentAdapter(clock);
        tx = new StandaloneTransactionAdapter();
        meterRegistry = new SimpleMeterRegistry();
        ids = new TsidGenerator(1, clock);
        metrics = new MicrometerPurchaseMetricsAdapter(meterRegistry, audits, ids);

        CaffeineLocalCacheAdapter cache = new CaffeineLocalCacheAdapter(
                500, Duration.ofMinutes(30), 2000, Duration.ofMillis(50), 1000, Duration.ofMinutes(5));
        executeRefund = new ExecuteRefundUseCase(
                refunds, ordersAndQuota, audits, payment, ordersAndQuota, tx, metrics, ids, clock);
        getOrCreatePayment = new GetOrCreatePaymentUseCase(
                ordersAndQuota, payment, ordersAndQuota, ordersAndQuota, tx, clock);
        deductChannel = new DeductChannelInventoryUseCase(
                ordersAndQuota, campaigns, audits, inventory, ordersAndQuota, tx, metrics, ids, clock);
        cancelOrder = new CancelOrderUseCase(
                ordersAndQuota, campaigns, audits, ordersAndQuota, ordersAndQuota, cache, ordersAndQuota, tx, ids, clock);
        paymentNotify = new HandlePaymentNotificationUseCase(
                ordersAndQuota, campaigns, audits, cancelOrder, executeRefund,
                ordersAndQuota, ordersAndQuota, ordersAndQuota, tx, metrics, ids, clock);
        reconcileInternal = new ReconcileInternalInventoryUseCase(
                campaigns, ordersAndQuota, refunds, audits, ordersAndQuota, reconciliations, metrics, ids, clock);
        reconcilePayment = new ReconcilePaymentUseCase(
                ordersAndQuota, refunds, payment, getOrCreatePayment, paymentNotify,
                executeRefund, reconciliations, metrics, ids, clock);
        reconcileExternal = new ReconcileExternalInventoryUseCase(
                campaigns, ordersAndQuota, inventory, deductChannel, reconciliations, metrics, ids, clock);
    }

    @Test
    void t101_redisReconcileDoesNotDoubleSubtractCommittedReservationOrDoubleRestoreUnsyncedCancel() {
        Instant t0 = currentTime.get();
        Campaign campaign = Campaign.createNew(100L, "Wave4-T101", t0.minusSeconds(60), t0.plusSeconds(3600),
                List.of(new Campaign.SkuSpec("sku-1", "99.00", 10)), t0.minusSeconds(600));
        campaigns.saveNew(campaign);
        ordersAndQuota.warmupStock(100L, "sku-1", 10, Duration.ofHours(2));

        // 1) Order committed in MySQL (remaining=9, pending=1), Redis decremented to 9,
        //    AND its reservation entry still exists in seckill:resv (uncleaned post-commit HSET).
        long ticket1 = ids.nextId();
        ordersAndQuota.reserveStock(100L, "sku-1", ticket1, "u1", t0);
        assertEquals(9, ordersAndQuota.getCurrentStock(100L, "sku-1").orElseThrow());
        assertTrue(campaigns.deductOneStock(100L, "sku-1"));
        assertEquals(SeckillOrderRepository.InsertResult.INSERTED, ordersAndQuota.insert(SeckillOrder.createPending(
                ids.nextId(), ticket1, "u1", 100L, "sku-1", Money.parse("99.00", "price"), t0)));

        // Reconcile must NOT treat committed ticket1 as an uncommitted reservation (must NOT lower Redis 9 -> 8),
        // and must clean up the stale reservation entry cleanly.
        assertEquals(0, reconcileInternal.reconcileCampaign(campaign, "BATCH-T101-A"));
        assertEquals(9, ordersAndQuota.getCurrentStock(100L, "sku-1").orElseThrow());
        assertTrue(ordersAndQuota.findReservationTicketIds(100L, "sku-1").isEmpty());

        // 2) Order canceled in MySQL (remaining=10, redisSynced=false), Redis still at 9 awaiting stock_restore.lua.
        //    Reconcile must recognize unsyncedCanceled=1 and NOT double-restore Redis upward to 10!
        long order1Id = ordersAndQuota.findByTicketId(ticket1).orElseThrow().orderId();
        assertTrue(ordersAndQuota.casTransitionToCanceled(order1Id, CancelReason.USER_CANCEL, t0.plusSeconds(10), t0.plusSeconds(10)));
        assertTrue(campaigns.restoreOneStock(100L, "sku-1"));
        assertEquals(10, campaigns.findSku(100L, "sku-1").orElseThrow().remainingStock());
        assertEquals(9, ordersAndQuota.getCurrentStock(100L, "sku-1").orElseThrow());

        assertEquals(0, reconcileInternal.reconcileCampaign(campaign, "BATCH-T101-B"));
        assertEquals(9, ordersAndQuota.getCurrentStock(100L, "sku-1").orElseThrow());

        // Now stock_restore.lua runs once -> Redis reaches exact 10 (never 11).
        cancelOrder.syncCanceledOrderToRedis(order1Id);
        assertEquals(10, ordersAndQuota.getCurrentStock(100L, "sku-1").orElseThrow());
    }

    @Test
    void t102_compensateDrainsOver200BacklogAcrossPagesAndShortCircuitsBrokenMq() {
        Instant t0 = currentTime.get();
        int total = 240;
        // Respect BR-5 (max 100 stock per SKU) using 3 SKUs x 100 stock = 300 capacity.
        Campaign campaign = Campaign.createNew(200L, "Wave4-T102", t0.minusSeconds(300), t0.plusSeconds(3600),
                List.of(
                        new Campaign.SkuSpec("sku-batch-0", "50.00", 100),
                        new Campaign.SkuSpec("sku-batch-1", "50.00", 100),
                        new Campaign.SkuSpec("sku-batch-2", "50.00", 100)),
                t0.minusSeconds(600));
        campaigns.saveNew(campaign);
        for (int s = 0; s < 3; s++) {
            inventory.registerSku("sku-batch-" + s, "Batch Item " + s, "https://cdn/batch.png");
        }

        for (int i = 0; i < total; i++) {
            String skuId = "sku-batch-" + (i / 80);
            String userId = "user-" + i;
            long ticketId = ids.nextId();
            long orderId = ids.nextId();
            assertTrue(campaigns.deductOneStock(200L, skuId));
            ordersAndQuota.insert(SeckillOrder.createPending(
                    orderId, ticketId, userId, 200L, skuId, Money.parse("50.00", "price"), t0));
            assertTrue(ordersAndQuota.casTransitionToPaid(
                    orderId, "PAY-" + i, t0.plusSeconds(1), t0.plusSeconds(1), new BigDecimal("50.00"), t0.plusSeconds(1)));
            assertTrue(campaigns.confirmPaidStock(200L, skuId));
        }

        // Advance past 10s scan cooldown.
        currentTime.set(t0.plusSeconds(30));

        // Inject failing MQ port to verify MQ short-circuits after ONE attempt (never 240x timeouts).
        AtomicInteger mqPublishCalls = new AtomicInteger(0);
        OrderAsyncEventPort failingMq = new OrderAsyncEventPort() {
            @Override public void publishPaymentCreate(long orderId, Duration delay) {
                mqPublishCalls.incrementAndGet();
                throw new IllegalStateException("mq down");
            }
            @Override public void publishChannelDeduct(long orderId, long campaignId, String skuId, Instant paidAt, Duration delay) {
                mqPublishCalls.incrementAndGet();
                throw new IllegalStateException("mq down");
            }
            @Override public void publishRedisSync(long orderId, long campaignId, String skuId, Duration delay) {
                mqPublishCalls.incrementAndGet();
                throw new IllegalStateException("mq down");
            }
            @Override public void publishAuditEvent(AuditEvent event) {
                audits.saveIgnore(event);
            }
        };

        CompensateOrderAsyncUseCase compensator = new CompensateOrderAsyncUseCase(
                ordersAndQuota, failingMq, getOrCreatePayment, deductChannel, cancelOrder, metrics, clock);

        CompensateOrderAsyncUseCase.CompensationSummary summary = compensator.execute(true);
        assertEquals(total, summary.channelDeductCompensated());
        assertEquals(1, mqPublishCalls.get(), "MQ outage must short-circuit after first failure in sweep");
        assertEquals(total, inventory.ledgerSnapshot().size(), "All 240 orders across 2 pages must be deducted");
        assertEquals(total, meterRegistry.get("seckill.backlog.tasks").tag("queue", "channel_deduct").gauge().value());
    }

    @Test
    void t103_rebuildsAllLostAuditEventTypesIdempotentlyFromAuthoritativeTables() {
        Instant t0 = currentTime.get();
        Campaign campaign = Campaign.createNew(300L, "Wave4-T103", t0.minusSeconds(60), t0.plusSeconds(3600),
                List.of(new Campaign.SkuSpec("sku-audit", "88.00", 5)), t0.minusSeconds(600));
        campaigns.saveNew(campaign);

        // Order A: PAID + EXTERNAL_DEDUCTED (zero pre-existing audits simulating MQ audit outage).
        long orderA = ids.nextId();
        assertTrue(campaigns.deductOneStock(300L, "sku-audit"));
        ordersAndQuota.insert(SeckillOrder.createPending(
                orderA, ids.nextId(), "uA", 300L, "sku-audit", Money.parse("88.00", "price"), t0));
        assertTrue(ordersAndQuota.casTransitionToPaid(
                orderA, "PAY-A", t0.plusSeconds(5), t0.plusSeconds(5), new BigDecimal("88.00"), t0.plusSeconds(5)));
        assertTrue(campaigns.confirmPaidStock(300L, "sku-audit"));
        assertTrue(ordersAndQuota.casMarkChannelDeductSucceeded(orderA, t0.plusSeconds(6)));
        assertTrue(campaigns.incrementExternalDeductedStock(300L, "sku-audit"));

        // Order B: CANCELED (USER_CANCEL) + REFUNDED record.
        long orderB = ids.nextId();
        assertTrue(campaigns.deductOneStock(300L, "sku-audit"));
        ordersAndQuota.insert(SeckillOrder.createPending(
                orderB, ids.nextId(), "uB", 300L, "sku-audit", Money.parse("88.00", "price"), t0));
        assertTrue(ordersAndQuota.casTransitionToCanceled(orderB, CancelReason.USER_CANCEL, t0.plusSeconds(8), t0.plusSeconds(8)));
        assertTrue(campaigns.restoreOneStock(300L, "sku-audit"));
        RefundRecord ref = RefundRecord.createInitial(
                ids.nextId(), orderB, "PAY-B", RefundReason.LATE_PAYMENT_AFTER_CANCEL,
                new BigDecimal("88.00"), t0.plusSeconds(9), t0.plusSeconds(10));
        assertTrue(refunds.insertIfAbsent(ref));
        assertTrue(refunds.claimDue("PAY-B", t0.plusSeconds(10), t0.plusSeconds(40)));
        RefundRecord claimedRef = refunds.findByPaymentId("PAY-B").orElseThrow();
        assertTrue(refunds.casUpdateClaimed(claimedRef.markRefunded("EXT-RF-B", t0.plusSeconds(12)), claimedRef.leaseVersion()));

        assertTrue(audits.findByCampaignAndSku(300L, "sku-audit").isEmpty());

        reconcileInternal.reconcileCampaign(campaign, "BATCH-T103-1");
        int countAfterFirst = audits.findByCampaignAndSku(300L, "sku-audit").size();
        // Run twice to prove strict idempotency.
        reconcileInternal.reconcileCampaign(campaign, "BATCH-T103-2");
        assertEquals(countAfterFirst, audits.findByCampaignAndSku(300L, "sku-audit").size());

        assertTrue(audits.existsByOrderAndType(orderA, AuditEventType.STOCK_DEDUCT));
        assertTrue(audits.existsByOrderAndType(orderA, AuditEventType.ORDER_PAID));
        assertTrue(audits.existsByOrderAndType(orderA, AuditEventType.EXTERNAL_DEDUCT));

        assertTrue(audits.existsByOrderAndType(orderB, AuditEventType.STOCK_DEDUCT));
        assertTrue(audits.existsByOrderAndType(orderB, AuditEventType.ORDER_CANCELED_USER));
        assertTrue(audits.existsByOrderAndType(orderB, AuditEventType.STOCK_RESTORE));
        assertTrue(audits.existsByOrderAndType(orderB, AuditEventType.REFUND_INITIATED));
        assertTrue(audits.existsByOrderAndType(orderB, AuditEventType.REFUND_FINALIZED));
    }

    @Test
    void t104_undersellAttributionCountsFaultsQuantitativelyAndSubtractsLate15mCancels() {
        Instant start = currentTime.get();
        Instant end = start.plus(Duration.ofHours(1));
        Campaign campaign = Campaign.createNew(400L, "Wave4-T104", start, end,
                List.of(new Campaign.SkuSpec("sku-u", "10.00", 10)), start.minusSeconds(600));
        campaigns.saveNew(campaign);

        // 4 sold, 2 canceled within final 15 minutes (explained), 4 unexplained remaining.
        for (int i = 0; i < 4; i++) {
            String u = "paid-" + i;
            assertTrue(campaigns.deductOneStock(400L, "sku-u"));
            long oid = ids.nextId();
            ordersAndQuota.insert(SeckillOrder.createPending(
                    oid, ids.nextId(), u, 400L, "sku-u", Money.parse("10.00", "price"), start.plusSeconds(10)));
            assertTrue(ordersAndQuota.casTransitionToPaid(
                    oid, "P-" + i, start.plusSeconds(20), start.plusSeconds(20), new BigDecimal("10.00"), start.plusSeconds(20)));
            assertTrue(campaigns.confirmPaidStock(400L, "sku-u"));
        }
        for (int i = 0; i < 2; i++) {
            String u = "late-cancel-" + i;
            Instant cancelAt = end.minus(Duration.ofMinutes(5));
            assertTrue(campaigns.deductOneStock(400L, "sku-u"));
            long oid = ids.nextId();
            ordersAndQuota.insert(SeckillOrder.createPending(
                    oid, ids.nextId(), u, 400L, "sku-u", Money.parse("10.00", "price"), end.minus(Duration.ofMinutes(25))));
            assertTrue(ordersAndQuota.casTransitionToCanceled(oid, CancelReason.TIMEOUT, cancelAt, cancelAt));
            assertTrue(campaigns.restoreOneStock(400L, "sku-u"));
        }

        // Only 1 SKU fault rejection + 1 campaign-scoped (Auth outage) rejection = 2 total fault rejections.
        // Remaining stock is 6; subtracting 2 late cancels leaves 4 unexplained, capped quantitatively by 2 faults!
        metrics.recordLocalFaultRejection(400L, "sku-u", start.plusSeconds(100));
        metrics.recordLocalFaultRejection(400L, "", start.plusSeconds(101));
        metrics.flushFaults();

        currentTime.set(end.plusSeconds(60));
        reconcileInternal.reconcileCampaign(campaign, "BATCH-T104");

        Optional<ReconciliationDiff> undersellDiff = reconciliations.findAll().stream()
                .filter(d -> d.diffType() == DiffType.LOCAL_FAULT_UNDERSELL)
                .findFirst();
        assertTrue(undersellDiff.isPresent());
        String actual = undersellDiff.get().actualDetail();
        assertTrue(actual.contains("remainingAtEnd=6"), actual);
        assertTrue(actual.contains("lateCancelRestored=2"), actual);
        assertTrue(actual.contains("faultRejections=2"), actual);
        assertTrue(actual.contains("faultAttributedUndersell=2"), actual);
    }

    @Test
    void t107_t108_t131_paymentReconcilePaginatesOver200CanceledOrdersAndTracksOpenToHealedAndP0Escalation() {
        Instant t0 = currentTime.get();
        Campaign campaign = Campaign.createNew(500L, "Wave4-T107", t0.minusSeconds(1200), t0.plusSeconds(1200),
                List.of(new Campaign.SkuSpec("sku-p", "20.00", 100)), t0.minusSeconds(1800));
        campaigns.saveNew(campaign);

        // Insert 230 canceled orders with paymentId within the 30m window; only the 225th was paid remotely!
        long latePaidOrderId = 0L;
        String latePaidPaymentId = null;
        for (int i = 0; i < 230; i++) {
            String u = "cu-" + i;
            long oid = ids.nextId();
            Instant createdAt = t0.minusSeconds(600).plusMillis(i);
            Instant canceledAt = t0.minusSeconds(300).plusMillis(i);
            ordersAndQuota.insert(SeckillOrder.createPending(
                    oid, ids.nextId(), u, 500L, "sku-p", Money.parse("20.00", "price"), createdAt));
            String pid = "PAY-C-" + i;
            ordersAndQuota.markPaymentCreated(oid, pid, createdAt.plusMillis(1),
                    createdAt.plus(Duration.ofMinutes(15)), createdAt.plusMillis(1));
            assertTrue(ordersAndQuota.casTransitionToCanceled(oid, CancelReason.USER_CANCEL, canceledAt, canceledAt));
            if (i == 224) {
                latePaidOrderId = oid;
                latePaidPaymentId = pid;
                payment.markRemotePaid(pid, oid, canceledAt.plusSeconds(5), new BigDecimal("20.00"));
            }
        }

        // First incremental pass with refund gateway unavailable -> must paginate past 200, detect order #224,
        // and leave diff OPEN (NOT falsely AUTO_HEALED!).
        payment.setRefundUnavailable(true);
        reconcilePayment.reconcileIncremental("BATCH-T107-1");

        final long targetOid = latePaidOrderId;
        final String targetPid = latePaidPaymentId;
        ReconciliationDiff openP2 = reconciliations.findAll().stream()
                .filter(d -> d.diffType() == DiffType.P2_CANCELED_PAID_NO_REFUND && d.orderId() == targetOid)
                .findFirst().orElseThrow();
        assertEquals(ResolutionStatus.OPEN, openP2.resolutionStatus());
        assertEquals(RefundStatus.REFUNDING, refunds.findByPaymentId(targetPid).orElseThrow().status());

        // Recover refund gateway & advance past retry window -> execute refund -> next incremental pass resolves OPEN -> AUTO_HEALED!
        payment.setRefundUnavailable(false);
        currentTime.set(t0.plusSeconds(30));
        assertEquals(1, executeRefund.retryDueRefunds(50));
        assertEquals(RefundStatus.REFUNDED, refunds.findByPaymentId(targetPid).orElseThrow().status());

        reconcilePayment.reconcileIncremental("BATCH-T107-2");
        ReconciliationDiff healedP2 = reconciliations.findAll().stream()
                .filter(d -> d.diffType() == DiffType.P2_CANCELED_PAID_NO_REFUND && d.orderId() == targetOid)
                .findFirst().orElseThrow();
        assertEquals(ResolutionStatus.AUTO_HEALED, healedP2.resolutionStatus());

        // T108: Stuck REFUNDING (>60s) starts as P1 OPEN, then escalates to P0 OPEN upon explicit terminal REFUND_FAILED.
        long stuckOid = ids.nextId();
        ordersAndQuota.insert(SeckillOrder.createPending(
                stuckOid, ids.nextId(), "u-stuck", 500L, "sku-p", Money.parse("20.00", "price"), t0.minusSeconds(200)));
        String stuckPid = "PAY-STUCK";
        RefundRecord stuckRef = RefundRecord.createInitial(
                ids.nextId(), stuckOid, stuckPid, RefundReason.LATE_PAYMENT_AFTER_CANCEL,
                new BigDecimal("20.00"), t0.minusSeconds(180), t0.minusSeconds(120));
        assertTrue(refunds.insertIfAbsent(stuckRef));

        payment.setRefundUnavailable(true);
        reconcilePayment.reconcileIncremental("BATCH-T108-P1");
        ReconciliationDiff p5P1 = reconciliations.findAll().stream()
                .filter(d -> d.diffType() == DiffType.P5_REFUND_STUCK_OR_FAILED && d.orderId() == stuckOid)
                .findFirst().orElseThrow();
        assertEquals(DiffSeverity.P1, p5P1.severity());
        assertEquals(500L, p5P1.campaignId());
        assertEquals("sku-p", p5P1.skuId());

        // Gateway returns explicit terminal REFUND_FAILED -> escalates P1 -> P0 OPEN.
        payment.setRefundUnavailable(false);
        payment.setForceRefundFailed(true);
        currentTime.set(currentTime.get().plusSeconds(60));
        reconcilePayment.reconcileIncremental("BATCH-T108-P0");
        ReconciliationDiff p5P0 = reconciliations.findAll().stream()
                .filter(d -> d.diffType() == DiffType.P5_REFUND_STUCK_OR_FAILED && d.orderId() == stuckOid)
                .findFirst().orElseThrow();
        assertEquals(DiffSeverity.P0, p5P0.severity());
        assertEquals(ResolutionStatus.OPEN, p5P0.resolutionStatus());

        // T131: StandalonePaymentAdapter.queryPaymentReconciliationRecords filters by paidAt (not createdAt).
        Instant createdEarly = t0.minus(Duration.ofHours(5));
        Instant paidInside = t0.plusSeconds(5);
        long latePayOid = ids.nextId();
        payment.createPayment(latePayOid, "u-win", "sku-p", 1);
        String winPid = payment.queryPaymentReconciliationRecords(null, null).stream()
                .filter(r -> r.orderId() == latePayOid).findFirst().orElseThrow().paymentId();
        payment.markRemotePaid(winPid, latePayOid, paidInside, new BigDecimal("20.00"));
        assertTrue(payment.queryPaymentReconciliationRecords(t0, t0.plusSeconds(20)).stream()
                .anyMatch(r -> r.paymentId().equals(winPid)));
        assertTrue(payment.queryPaymentReconciliationRecords(createdEarly.minusSeconds(10), createdEarly.plusSeconds(10)).isEmpty());

        // T131: L2 external inventory count conservation detects missing external deduction (PAID + NONE)
        //       and reconciles back to SUCCEEDED with AUTO_HEALED diff.
        long extOid = ids.nextId();
        assertTrue(campaigns.deductOneStock(500L, "sku-p"));
        SeckillOrder brokenPaid = new SeckillOrder(
                extOid, ids.nextId(), "u-ext", 500L, "sku-p", 1,
                Money.parse("20.00", "price"), OrderStatus.PAID, 0L,
                "PAY-EXT", t0, t0.plus(Duration.ofMinutes(15)),
                t0.plusSeconds(2), t0.plusSeconds(2), new BigDecimal("20.00"),
                null, null, RefundStatus.NONE, PaymentSyncState.CREATED, false,
                ChannelDeductStatus.NONE, true, 1L, t0, t0.plusSeconds(2));
        ordersAndQuota.insert(brokenPaid);
        assertTrue(campaigns.confirmPaidStock(500L, "sku-p"));

        reconcileExternal.reconcileIncremental("BATCH-T131-EXT");
        assertEquals(ChannelDeductStatus.SUCCEEDED, ordersAndQuota.findById(extOid).orElseThrow().channelDeductStatus());
        ReconciliationDiff extDiff = reconciliations.findAll().stream()
                .filter(d -> d.diffType() == DiffType.I1_MISSING_EXTERNAL_DEDUCT && d.orderId() == extOid)
                .findFirst().orElseThrow();
        assertEquals(ResolutionStatus.AUTO_HEALED, extDiff.resolutionStatus());
    }
}
