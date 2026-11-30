package com.xfwang1993.seckill.infrastructure.standalone;

import com.xfwang1993.seckill.application.order.CancelOrderUseCase;
import com.xfwang1993.seckill.application.order.DeductChannelInventoryUseCase;
import com.xfwang1993.seckill.application.order.ExecuteRefundUseCase;
import com.xfwang1993.seckill.application.order.GetOrCreatePaymentUseCase;
import com.xfwang1993.seckill.application.order.HandlePaymentNotificationUseCase;
import com.xfwang1993.seckill.application.order.VerifyTimeoutOrdersUseCase;
import com.xfwang1993.seckill.application.port.OrderAsyncEventPort;
import com.xfwang1993.seckill.application.port.PaymentGatewayPort;
import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.application.port.PurchaseQueuePort;
import com.xfwang1993.seckill.application.purchase.ProcessOrderCreationUseCase;
import com.xfwang1993.seckill.application.purchase.SubmitPurchaseUseCase;
import com.xfwang1993.seckill.domain.audit.AuditEvent;
import com.xfwang1993.seckill.domain.audit.AuditEventRepository;
import com.xfwang1993.seckill.domain.audit.AuditEventType;
import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.order.ChannelDeductStatus;
import com.xfwang1993.seckill.domain.order.OrderStatus;
import com.xfwang1993.seckill.domain.order.RefundReason;
import com.xfwang1993.seckill.domain.order.RefundRecord;
import com.xfwang1993.seckill.domain.order.RefundStatus;
import com.xfwang1993.seckill.domain.order.SeckillOrder;
import com.xfwang1993.seckill.domain.purchase.SignedTicketCodec;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;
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
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Convergence verification tests for Wave 2 (T097, T098, T099, T100, T127, T128).
 */
class Wave2OrderPaymentConvergenceTest {

    private final AtomicReference<Instant> currentTime = new AtomicReference<>(Instant.parse("2026-11-30T10:00:00Z"));
    private final Clock clock = new Clock() {
        @Override public ZoneOffset getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(java.time.ZoneId zone) { return this; }
        @Override public Instant instant() { return currentTime.get(); }
    };

    private StandaloneCampaignRepository campaignRepo;
    private StandaloneOrderAndQuotaAdapter store;
    private StandaloneAuditEventRepository auditRepo;
    private StandaloneRefundRecordRepository refundRepo;
    private StandaloneInventoryAdapter inventory;
    private StandalonePaymentAdapter payment;
    private StandaloneTransactionAdapter tx;
    private Queue<PurchaseQueuePort.OrderCreateMessage> queue;
    private CaffeineLocalCacheAdapter localCache;
    private PurchaseMetricsPort metrics;
    private TsidGenerator idGen;
    private SignedTicketCodec ticketCodec;

    private SubmitPurchaseUseCase submitPurchase;
    private ProcessOrderCreationUseCase processOrder;
    private GetOrCreatePaymentUseCase getOrCreatePayment;
    private CancelOrderUseCase cancelOrder;
    private ExecuteRefundUseCase executeRefund;
    private HandlePaymentNotificationUseCase handlePayment;
    private DeductChannelInventoryUseCase deductChannel;

    @BeforeEach
    void setUp() {
        currentTime.set(Instant.parse("2026-11-30T10:00:00Z"));
        campaignRepo = new StandaloneCampaignRepository();
        auditRepo = new StandaloneAuditEventRepository();
        store = new StandaloneOrderAndQuotaAdapter(clock, auditRepo);
        refundRepo = new StandaloneRefundRecordRepository();
        inventory = new StandaloneInventoryAdapter();
        payment = new StandalonePaymentAdapter(clock);
        tx = new StandaloneTransactionAdapter();
        queue = new ConcurrentLinkedQueue<>();
        store.setOrderCreateHandler(queue::add);
        localCache = new CaffeineLocalCacheAdapter();
        idGen = new TsidGenerator(1, clock);
        metrics = new MicrometerPurchaseMetricsAdapter(new SimpleMeterRegistry(), auditRepo, idGen);
        ticketCodec = new SignedTicketCodec("wave2-secret-key-at-least-32-bytes!");

        inventory.registerSku("sku-w2", "Wave2 Phone", "199.00");
        submitPurchase = new SubmitPurchaseUseCase(
                campaignRepo, store, auditRepo, localCache, store, store, store, store, tx, metrics, ticketCodec, idGen, clock);
        processOrder = new ProcessOrderCreationUseCase(
                campaignRepo, store, auditRepo, payment, store, store, store, store, tx, metrics, idGen, clock);
        getOrCreatePayment = new GetOrCreatePaymentUseCase(
                store, payment, store, store, tx, clock);
        cancelOrder = new CancelOrderUseCase(
                store, campaignRepo, auditRepo, store, store, localCache, store, tx, idGen, clock);
        executeRefund = new ExecuteRefundUseCase(
                refundRepo, store, auditRepo, payment, store, tx, metrics, idGen, clock);
        handlePayment = new HandlePaymentNotificationUseCase(
                store, campaignRepo, auditRepo, cancelOrder, executeRefund,
                store, store, store, tx, metrics, idGen, clock);
        deductChannel = new DeductChannelInventoryUseCase(
                store, campaignRepo, auditRepo, inventory, store, tx, metrics, idGen, clock);
    }

    private Campaign startActiveCampaign(int stock) {
        long cid = idGen.nextId();
        Instant now = currentTime.get();
        Campaign c = Campaign.createNew(cid, "Wave2", now.minusSeconds(10), now.plusSeconds(3600),
                List.of(new Campaign.SkuSpec("sku-w2", "99.00", stock)), now.minusSeconds(600));
        campaignRepo.saveNew(c);
        store.warmupStock(cid, "sku-w2", stock, Duration.ofHours(2));
        return c;
    }

    @Test
    void t097_unknownRemotePaymentStatusDefersCancelThenLaterPaidPromotesAndDeducts() {
        Campaign c = startActiveCampaign(2);
        submitPurchase.execute(new SubmitPurchaseUseCase.Command("u-unk", c.campaignId(), "sku-w2", null));
        SeckillOrder created = processOrder.execute(queue.poll()).orElseThrow();
        assertNotNull(created.paymentId());

        currentTime.set(created.payExpireTime().plusSeconds(10));

        AtomicReference<PaymentGatewayPort.RemotePaymentStatus> remoteStatus =
                new AtomicReference<>(PaymentGatewayPort.RemotePaymentStatus.UNKNOWN);
        PaymentGatewayPort customGateway = new PaymentGatewayPort() {
            @Override public CreatePaymentResult createPayment(long o, String u, String s, int q) {
                return payment.createPayment(o, u, s, q);
            }
            @Override public PaymentStatusSnapshot queryPaymentStatus(String pid) {
                return new PaymentStatusSnapshot(pid, created.orderId(), remoteStatus.get(),
                        remoteStatus.get() == RemotePaymentStatus.PAID ? currentTime.get().minusSeconds(30) : null,
                        new BigDecimal("99.00"));
            }
            @Override public RefundGatewayResult refund(String p, long o, String r) { return payment.refund(p, o, r); }
            @Override public List<PaymentReconciliationRecord> queryPaymentReconciliationRecords(Instant s, Instant e) { return List.of(); }
        };
        VerifyTimeoutOrdersUseCase customVerify = new VerifyTimeoutOrdersUseCase(
                store, customGateway, handlePayment, cancelOrder, metrics, clock);

        var s1 = customVerify.execute();
        assertEquals(1, s1.deferredOnError());
        assertEquals(0, s1.canceledTimeout());
        assertEquals(OrderStatus.PENDING_PAYMENT, store.findById(created.orderId()).orElseThrow().status());
        assertEquals(1, campaignRepo.findSku(c.campaignId(), "sku-w2").orElseThrow().pendingStock());

        remoteStatus.set(PaymentGatewayPort.RemotePaymentStatus.PAID);
        var s2 = customVerify.execute();
        assertEquals(1, s2.promotedPaid());
        SeckillOrder paid = store.findById(created.orderId()).orElseThrow();
        assertEquals(OrderStatus.PAID, paid.status());
        assertEquals(ChannelDeductStatus.PENDING, paid.channelDeductStatus());
        assertTrue(deductChannel.executeForOrder(paid.orderId()));
        assertEquals(1, campaignRepo.findSku(c.campaignId(), "sku-w2").orElseThrow().externalDeductedStock());
    }

    @Test
    void t098_outOfOrderPaidCallbackBeforeCreatePaymentReceiptBackfillsCreatedAtAndExpireTime() {
        Campaign c = startActiveCampaign(2);
        submitPurchase.execute(new SubmitPurchaseUseCase.Command("u-ooo", c.campaignId(), "sku-w2", null));
        var msg = queue.poll();

        AtomicReference<Instant> gatewayCreatedAt = new AtomicReference<>();
        PaymentGatewayPort racingPayment = new PaymentGatewayPort() {
            @Override public CreatePaymentResult createPayment(long orderId, String userId, String skuId, int quantity) {
                CreatePaymentResult res = payment.createPayment(orderId, userId, skuId, quantity);
                gatewayCreatedAt.set(res.createdAt());
                currentTime.set(res.createdAt().plusSeconds(2));
                handlePayment.execute(new HandlePaymentNotificationUseCase.Command(
                        res.paymentId(), orderId, HandlePaymentNotificationUseCase.EventType.PAID,
                        new BigDecimal("99.00"), res.createdAt().plusSeconds(1)));
                return res;
            }
            @Override public PaymentStatusSnapshot queryPaymentStatus(String p) { return payment.queryPaymentStatus(p); }
            @Override public RefundGatewayResult refund(String p, long o, String r) { return payment.refund(p, o, r); }
            @Override public List<PaymentReconciliationRecord> queryPaymentReconciliationRecords(Instant s, Instant e) { return List.of(); }
        };
        ProcessOrderCreationUseCase racingProcessor = new ProcessOrderCreationUseCase(
                campaignRepo, store, auditRepo, racingPayment, store, store, store, store, tx, metrics, idGen, clock);

        SeckillOrder processed = racingProcessor.execute(msg).orElseThrow();
        Instant expectedExpire = gatewayCreatedAt.get().plus(SeckillOrder.PAYMENT_WINDOW);

        assertEquals(OrderStatus.PAID, processed.status());
        assertEquals(gatewayCreatedAt.get(), processed.paymentCreatedAt());
        assertEquals(expectedExpire, processed.payExpireTime());

        assertTrue(getOrCreatePayment.compensateAsync(processed.orderId()));
        SeckillOrder queried = store.findById(processed.orderId()).orElseThrow();
        assertEquals(gatewayCreatedAt.get(), queried.paymentCreatedAt());
        assertEquals(expectedExpire, queried.payExpireTime());
        assertEquals(OrderStatus.PAID, queried.status());

        DomainException ex = assertThrows(DomainException.class, () -> getOrCreatePayment.execute("u-ooo", processed.orderId()));
        assertEquals(BusinessErrorCode.INVALID_STATE, ex.errorCode());
    }

    @Test
    void t100_paidAtRecordsFirstProcessedTimeAndPerPaymentAmountAndEventTimePreserved() {
        Campaign c = startActiveCampaign(3);
        submitPurchase.execute(new SubmitPurchaseUseCase.Command("u-paid", c.campaignId(), "sku-w2", null));
        SeckillOrder order = processOrder.execute(queue.poll()).orElseThrow();

        Instant upstreamEvent1 = currentTime.get().minus(Duration.ofMinutes(4));
        Instant firstProcessedTime = currentTime.get().plusSeconds(10);
        currentTime.set(firstProcessedTime);

        handlePayment.execute(new HandlePaymentNotificationUseCase.Command(
                order.paymentId(), order.orderId(), HandlePaymentNotificationUseCase.EventType.PAID,
                new BigDecimal("98.50"), upstreamEvent1));

        SeckillOrder afterFirst = store.findById(order.orderId()).orElseThrow();
        assertEquals(OrderStatus.PAID, afterFirst.status());
        assertEquals(firstProcessedTime, afterFirst.paidAt());
        assertEquals(upstreamEvent1, afterFirst.paidEventTime());
        assertEquals(0, new BigDecimal("98.50").compareTo(afterFirst.paidAmount()));

        currentTime.set(firstProcessedTime.plusSeconds(60));
        handlePayment.execute(new HandlePaymentNotificationUseCase.Command(
                order.paymentId(), order.orderId(), HandlePaymentNotificationUseCase.EventType.PAID,
                new BigDecimal("111.00"), upstreamEvent1.plusSeconds(30)));
        SeckillOrder afterReplay = store.findById(order.orderId()).orElseThrow();
        assertEquals(firstProcessedTime, afterReplay.paidAt());
        assertEquals(upstreamEvent1, afterReplay.paidEventTime());
        assertEquals(0, new BigDecimal("98.50").compareTo(afterReplay.paidAmount()));

        Instant dupEventTime = currentTime.get().minusSeconds(5);
        handlePayment.execute(new HandlePaymentNotificationUseCase.Command(
                "pay-dup-2", order.orderId(), HandlePaymentNotificationUseCase.EventType.PAID,
                new BigDecimal("99.99"), dupEventTime));
        RefundRecord dupRefund = refundRepo.findByPaymentId("pay-dup-2").orElseThrow();
        assertEquals(RefundReason.DUPLICATE_PAYMENT, dupRefund.reason());
        assertEquals(0, new BigDecimal("99.99").compareTo(dupRefund.paidAmount()));
        assertEquals(dupEventTime, dupRefund.paidEventTime());
        assertEquals(order.paymentId(), store.findById(order.orderId()).orElseThrow().paymentId());
        assertEquals(0, new BigDecimal("98.50").compareTo(store.findById(order.orderId()).orElseThrow().paidAmount()));

        submitPurchase.execute(new SubmitPurchaseUseCase.Command("u-late", c.campaignId(), "sku-w2", null));
        SeckillOrder canceledOrder = processOrder.execute(queue.poll()).orElseThrow();
        cancelOrder.cancelByUser("u-late", canceledOrder.orderId());
        Instant lateEventTime = currentTime.get().minusSeconds(3);
        handlePayment.execute(new HandlePaymentNotificationUseCase.Command(
                canceledOrder.paymentId(), canceledOrder.orderId(), HandlePaymentNotificationUseCase.EventType.PAID,
                new BigDecimal("88.88"), lateEventTime));
        RefundRecord lateRefund = refundRepo.findByPaymentId(canceledOrder.paymentId()).orElseThrow();
        assertEquals(RefundReason.LATE_PAYMENT_AFTER_CANCEL, lateRefund.reason());
        assertEquals(0, new BigDecimal("88.88").compareTo(lateRefund.paidAmount()));
        assertEquals(lateEventTime, lateRefund.paidEventTime());
    }

    @Test
    void t127_retrySuccessClearsFailReasonAndAggregatesMultiRefundStatuses() {
        Campaign c = startActiveCampaign(2);
        submitPurchase.execute(new SubmitPurchaseUseCase.Command("u-ref", c.campaignId(), "sku-w2", null));
        SeckillOrder order = processOrder.execute(queue.poll()).orElseThrow();
        handlePayment.execute(new HandlePaymentNotificationUseCase.Command(
                order.paymentId(), order.orderId(), HandlePaymentNotificationUseCase.EventType.PAID,
                new BigDecimal("99.00"), currentTime.get()));

        AtomicBoolean failNext = new AtomicBoolean(true);
        PaymentGatewayPort flakyRefund = new PaymentGatewayPort() {
            @Override public CreatePaymentResult createPayment(long o, String u, String s, int q) { return payment.createPayment(o, u, s, q); }
            @Override public PaymentStatusSnapshot queryPaymentStatus(String p) { return payment.queryPaymentStatus(p); }
            @Override public RefundGatewayResult refund(String pid, long oid, String reason) {
                if (failNext.get()) {
                    throw new RuntimeException("long-err-" + "E".repeat(400));
                }
                return new RefundGatewayResult(pid, "ext-ok-" + pid, RemoteRefundStatus.REFUNDED, null);
            }
            @Override public List<PaymentReconciliationRecord> queryPaymentReconciliationRecords(Instant s, Instant e) { return List.of(); }
        };
        ExecuteRefundUseCase customRefund = new ExecuteRefundUseCase(
                refundRepo, store, auditRepo, flakyRefund, store, tx, metrics, idGen, clock);

        RefundRecord r1 = customRefund.initiateAndExecute(order.orderId(), "pay-extra-1", RefundReason.DUPLICATE_PAYMENT,
                new BigDecimal("99.00"), currentTime.get());
        assertEquals(RefundStatus.REFUNDING, r1.status());
        assertEquals(RefundRecord.MAX_FAIL_REASON_LENGTH, r1.failReason().length());

        RefundRecord r2 = customRefund.initiateAndExecute(order.orderId(), "pay-extra-2", RefundReason.DUPLICATE_PAYMENT,
                new BigDecimal("99.00"), currentTime.get());
        assertEquals(RefundStatus.REFUNDING, r2.status());

        failNext.set(false);
        currentTime.set(currentTime.get().plusSeconds(15));
        RefundRecord r1Done = customRefund.invokeRefundGateway(r1);
        assertEquals(RefundStatus.REFUNDED, r1Done.status());
        assertNull(r1Done.failReason());
        assertEquals(RefundStatus.REFUNDING, store.findById(order.orderId()).orElseThrow().refundStatus());

        RefundRecord r2Done = customRefund.invokeRefundGateway(r2);
        assertEquals(RefundStatus.REFUNDED, r2Done.status());
        assertEquals(RefundStatus.REFUNDED, store.findById(order.orderId()).orElseThrow().refundStatus());
    }

    @Test
    void t128_afterCommitAuditFailureNeverBreaksCancelOrPaymentCommit() {
        Campaign c = startActiveCampaign(2);
        submitPurchase.execute(new SubmitPurchaseUseCase.Command("u-iso", c.campaignId(), "sku-w2", null));
        SeckillOrder order = processOrder.execute(queue.poll()).orElseThrow();

        OrderAsyncEventPort failingAuditMq = new OrderAsyncEventPort() {
            @Override public void publishPaymentCreate(long orderId, Duration delay) { }
            @Override public void publishChannelDeduct(long orderId, long cid, String skuId, Instant paidAt, Duration delay) { }
            @Override public void publishRedisSync(long orderId, long cid, String skuId, Duration delay) { }
            @Override public void publishAuditEvent(AuditEvent event) { throw new RuntimeException("mq-down"); }
        };
        AuditEventRepository failingAuditRepo = new AuditEventRepository() {
            @Override public boolean saveIgnore(AuditEvent event) { throw new RuntimeException("audit-db-down"); }
            @Override public void saveBatchIgnore(List<AuditEvent> events) { throw new RuntimeException("audit-db-down"); }
            @Override public Optional<AuditEvent> findByBizRefAndType(String bizRefId, AuditEventType eventType) { return Optional.empty(); }
            @Override public List<AuditEvent> findByCampaignAndSku(long campaignId, String skuId) { return List.of(); }
            @Override public boolean existsByOrderAndType(long orderId, AuditEventType eventType) { return false; }
        };

        CancelOrderUseCase isolatedCancel = new CancelOrderUseCase(
                store, campaignRepo, failingAuditRepo, store, store, localCache, failingAuditMq, tx, idGen, clock);
        SeckillOrder canceled = isolatedCancel.cancelByUser("u-iso", order.orderId());
        assertEquals(OrderStatus.CANCELED, canceled.status());
        assertTrue(canceled.redisSynced());
        assertEquals(2, store.getCurrentStock(c.campaignId(), "sku-w2").orElseThrow());

        // Also test HandlePaymentNotificationUseCase when post-commit audit & campaign lookup fail.
        submitPurchase.execute(new SubmitPurchaseUseCase.Command("u-pay-iso", c.campaignId(), "sku-w2", null));
        SeckillOrder order2 = processOrder.execute(queue.poll()).orElseThrow();
        HandlePaymentNotificationUseCase isolatedPay = new HandlePaymentNotificationUseCase(
                store, campaignRepo, failingAuditRepo, cancelOrder, executeRefund,
                store, store, failingAuditMq, tx, metrics, idGen, clock);
        assertDoesNotThrow(() -> isolatedPay.execute(new HandlePaymentNotificationUseCase.Command(
                order2.paymentId(), order2.orderId(), HandlePaymentNotificationUseCase.EventType.PAID,
                new BigDecimal("99.00"), currentTime.get())));
        assertEquals(OrderStatus.PAID, store.findById(order2.orderId()).orElseThrow().status());
    }
}
