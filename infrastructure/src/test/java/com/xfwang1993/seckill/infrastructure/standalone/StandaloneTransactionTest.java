package com.xfwang1993.seckill.infrastructure.standalone;

import com.xfwang1993.seckill.application.port.PurchaseQueuePort.OrderCreateMessage;
import com.xfwang1993.seckill.domain.audit.AuditEvent;
import com.xfwang1993.seckill.domain.audit.AuditEventType;
import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.order.CancelReason;
import com.xfwang1993.seckill.domain.order.RefundReason;
import com.xfwang1993.seckill.domain.order.RefundRecord;
import com.xfwang1993.seckill.domain.order.SeckillOrder;
import com.xfwang1993.seckill.domain.order.SeckillOrderRepository.InsertResult;
import com.xfwang1993.seckill.domain.reconciliation.DiffSeverity;
import com.xfwang1993.seckill.domain.reconciliation.DiffType;
import com.xfwang1993.seckill.domain.reconciliation.ReconciliationDiff;
import com.xfwang1993.seckill.domain.reconciliation.ReconciliationDomain;
import com.xfwang1993.seckill.domain.reconciliation.ResolutionStatus;
import com.xfwang1993.seckill.domain.shared.Money;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class StandaloneTransactionTest {
    private final StandaloneTransactionAdapter tx = new StandaloneTransactionAdapter();
    private final StandaloneCampaignRepository campaigns = new StandaloneCampaignRepository();
    private final StandaloneAuditEventRepository audits = new StandaloneAuditEventRepository();
    private final StandaloneOrderAndQuotaAdapter orders = new StandaloneOrderAndQuotaAdapter(Clock.systemUTC(), audits);
    private final StandaloneRefundRecordRepository refunds = new StandaloneRefundRecordRepository();
    private final StandaloneReconciliationRepository diffs = new StandaloneReconciliationRepository();
    private final Instant now = Instant.parse("2030-01-01T00:00:00Z");
    private final Campaign campaign = Campaign.createNew(1, "sale", now.plusSeconds(600), now.plusSeconds(1200),
            List.of(new Campaign.SkuSpec("sku", "1.00", 2)), now);
    private final SeckillOrder order = SeckillOrder.createPending(2, 3, "u", 1, "sku", Money.parse("1.00", "price"), now);

    @Test
    void rollbackRestoresAllTablesAndIndexesButLeavesRedisAndBrokerIndependent() {
        campaigns.saveNew(campaign);
        var sent = new ArrayList<OrderCreateMessage>();
        orders.setOrderCreateHandler(sent::add);
        var audit = new AuditEvent(4, 1, "sku", 2, "u", AuditEventType.STOCK_DEDUCT, -1, "3", null, "test", now);
        var refund = RefundRecord.createInitial(5, 2, "pay", RefundReason.DUPLICATE_PAYMENT, now);
        var diff = new ReconciliationDiff(6, "test", ReconciliationDomain.PAYMENT, DiffType.P4_DUPLICATE_PAYMENT,
                DiffSeverity.P1, 1L, "sku", 2, "pay", "", "", ResolutionStatus.OPEN, null, now);
        assertThrows(IllegalStateException.class, () -> tx.executeInTransactionWithoutResult(() -> {
            assertTrue(campaigns.deductOneStock(1, "sku"));
            assertEquals(InsertResult.INSERTED, orders.insert(order));
            assertTrue(orders.casTransitionToCanceled(2, CancelReason.USER_CANCEL, now, now));
            assertTrue(refunds.insertIfAbsent(refund));
            refunds.update(refund.markRefunded("remote-refund", now));
            assertTrue(audits.saveIgnore(audit));
            assertTrue(diffs.saveIfAbsent(diff));
            orders.warmupStock(1, "sku", 10, Duration.ofHours(1));
            orders.publishOrderCreateSync(new OrderCreateMessage(3, "u", 1, "sku", now, "trace"));
            tx.registerAfterCommit(() -> fail("Rollback invoked a commit callback"));
            throw new IllegalStateException("fail after partial writes");
        }));

        assertEquals(2, campaigns.findSku(1, "sku").orElseThrow().remainingStock());
        assertTrue(orders.findById(2).isEmpty());
        assertTrue(orders.findByTicketId(3).isEmpty());
        assertTrue(orders.findActiveByBusinessKey("u", 1, "sku").isEmpty());
        assertTrue(refunds.findByPaymentId("pay").isEmpty());
        assertTrue(audits.findByBizRefAndType("3", AuditEventType.STOCK_DEDUCT).isEmpty());
        assertTrue(diffs.findAll().isEmpty());
        assertEquals(10, orders.getCurrentStock(1, "sku").orElseThrow());
        assertEquals(1, sent.size());
        assertEquals(InsertResult.INSERTED, orders.insert(order));
        assertTrue(audits.saveIgnore(audit));
        assertTrue(diffs.saveIfAbsent(diff));
    }

    @Test
    void caughtNestedFailureMarksEnclosingTransactionRollbackOnly() {
        campaigns.saveNew(campaign);
        var called = new ArrayList<String>();
        assertThrows(IllegalStateException.class, () -> tx.executeInTransactionWithoutResult(() -> {
            campaigns.deductOneStock(1, "sku");
            tx.registerAfterCommit(() -> called.add("outer"));
            assertThrows(IllegalArgumentException.class, () -> tx.executeInTransactionWithoutResult(() -> {
                orders.insert(order);
                tx.registerAfterCommit(() -> called.add("inner"));
                throw new IllegalArgumentException("nested failure");
            }));
        }));
        assertEquals(2, campaigns.findSku(1, "sku").orElseThrow().remainingStock());
        assertTrue(orders.findById(2).isEmpty());
        assertTrue(called.isEmpty());
    }

    @Test
    void successfulNestedCallbacksRunInOrderAfterCommitAndCanStartNewTransaction() {
        var called = new ArrayList<String>();
        assertThrows(IllegalArgumentException.class, () -> tx.executeInTransactionWithoutResult(() -> {
            campaigns.saveNew(campaign);
            tx.registerAfterCommit(() -> called.add("outer"));
            tx.executeInTransactionWithoutResult(() -> {
                orders.insert(order);
                tx.registerAfterCommit(() -> tx.executeInTransactionWithoutResult(() -> {
                    assertTrue(orders.findById(2).isPresent());
                    assertTrue(campaigns.deductOneStock(1, "sku"));
                    called.add("nested");
                }));
            });
            assertTrue(called.isEmpty());
            tx.registerAfterCommit(() -> { throw new IllegalArgumentException("callback failed after commit"); });
        }));
        assertEquals(List.of("outer", "nested"), called);
        assertTrue(orders.findById(2).isPresent());
        assertEquals(1, campaigns.findSku(1, "sku").orElseThrow().remainingStock());
    }

    @Test
    void anotherThreadReadsOnlyCommittedRowsAndItsWritesSurviveRollback() throws Exception {
        campaigns.saveNew(campaign);
        try (var executor = Executors.newSingleThreadExecutor()) {
            var attempted = new CountDownLatch(1);
            var writer = new AtomicReference<Future<Boolean>>();
            assertThrows(IllegalStateException.class, () -> tx.executeInTransactionWithoutResult(() -> {
                orders.insert(order);
                writer.set(executor.submit(() -> {
                    attempted.countDown();
                    boolean dirty = orders.findByTicketId(3).isPresent();
                    campaigns.deductOneStock(1, "sku");
                    return dirty;
                }));
                try {
                    assertTrue(attempted.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException ex) {
                    throw new AssertionError(ex);
                }
                throw new IllegalStateException("rollback");
            }));
            assertFalse(writer.get().get(5, TimeUnit.SECONDS));
            assertEquals(1, campaigns.findSku(1, "sku").orElseThrow().remainingStock());
        }
    }
}
