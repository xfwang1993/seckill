package com.xfwang1993.seckill.infrastructure.scheduler;

import com.xfwang1993.seckill.application.order.DeductChannelInventoryUseCase;
import com.xfwang1993.seckill.application.order.ExecuteRefundUseCase;
import com.xfwang1993.seckill.application.order.GetOrCreatePaymentUseCase;
import com.xfwang1993.seckill.application.order.HandlePaymentNotificationUseCase;
import com.xfwang1993.seckill.application.port.InventorySystemPort;
import com.xfwang1993.seckill.application.port.PaymentGatewayPort;
import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.application.port.QuotaReservationPort;
import com.xfwang1993.seckill.application.reconciliation.ReconcileExternalInventoryUseCase;
import com.xfwang1993.seckill.application.reconciliation.ReconcileInternalInventoryUseCase;
import com.xfwang1993.seckill.application.reconciliation.ReconcilePaymentUseCase;
import com.xfwang1993.seckill.domain.audit.AuditEventType;
import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.order.RefundRecordRepository;
import com.xfwang1993.seckill.domain.order.SeckillOrderRepository;
import com.xfwang1993.seckill.domain.reconciliation.ReconciliationRepository;
import com.xfwang1993.seckill.domain.shared.TsidGenerator;
import com.xfwang1993.seckill.infrastructure.standalone.StandaloneAuditEventRepository;
import com.xfwang1993.seckill.infrastructure.standalone.StandaloneCampaignRepository;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Pure mock/standalone verification for {@link ReconciliationScheduler} cross-node durable checkpoints,
 * per-campaign failure isolation, MDC propagation, and graceful close (T118, T122, T131).
 */
class ReconciliationSchedulerIT {

    @Test
    void crossNodeDurableCheckpointIsolatesFailuresPropagatesMdcAndPreventsRerun() {
        Instant now = Instant.parse("2026-11-30T02:00:00Z");
        Clock clock = Clock.fixed(now, ZoneOffset.UTC);
        StandaloneCampaignRepository campaigns = new StandaloneCampaignRepository();
        StandaloneAuditEventRepository audits = new StandaloneAuditEventRepository();
        TsidGenerator ids = new TsidGenerator(1, clock);

        // Campaign 1001 fails during external ledger fetch; Campaign 1002 succeeds.
        Campaign c1 = Campaign.createNew(1001L, "FailOne", now.minus(Duration.ofHours(3)), now.minus(Duration.ofHours(1)),
                List.of(new Campaign.SkuSpec("sku-1", "10.00", 5)), now.minus(Duration.ofHours(5)));
        Campaign c2 = Campaign.createNew(1002L, "GoodTwo", now.minus(Duration.ofHours(3)), now.minus(Duration.ofHours(1)),
                List.of(new Campaign.SkuSpec("sku-2", "10.00", 5)), now.minus(Duration.ofHours(5)));
        campaigns.saveNew(c1);
        campaigns.saveNew(c2);

        SeckillOrderRepository orders = mock(SeckillOrderRepository.class);
        RefundRecordRepository refunds = mock(RefundRecordRepository.class);
        QuotaReservationPort quota = mock(QuotaReservationPort.class);
        ReconciliationRepository diffs = mock(ReconciliationRepository.class);
        PurchaseMetricsPort metrics = mock(PurchaseMetricsPort.class);
        PaymentGatewayPort payGateway = mock(PaymentGatewayPort.class);
        InventorySystemPort invGateway = mock(InventorySystemPort.class);

        when(orders.findByCampaignAndSku(anyLong(), anyString())).thenReturn(List.of());
        when(orders.findPaidBetween(any(), any(), any(), any(), anyLong(), org.mockito.ArgumentMatchers.anyInt())).thenReturn(List.of());
        when(payGateway.queryPaymentReconciliationRecords(any(), any())).thenReturn(List.of());

        AtomicInteger c2ExternalCalls = new AtomicInteger(0);
        AtomicReference<String> observedWorkerTraceId = new AtomicReference<>();
        when(invGateway.queryChannelDeductionLedger(anyLong(), anyString(), any(), any())).thenAnswer(inv -> {
            observedWorkerTraceId.set(MDC.get("traceId"));
            long cid = inv.getArgument(0);
            if (cid == 1001L) {
                throw new IllegalStateException("inventory rpc timeout on c1");
            }
            c2ExternalCalls.incrementAndGet();
            return List.of();
        });

        var internalUc = new ReconcileInternalInventoryUseCase(
                campaigns, orders, refunds, audits, quota, diffs, metrics, ids, clock);
        var paymentUc = new ReconcilePaymentUseCase(
                orders, refunds, payGateway, mock(GetOrCreatePaymentUseCase.class),
                mock(HandlePaymentNotificationUseCase.class), mock(ExecuteRefundUseCase.class),
                diffs, metrics, ids, clock);
        var externalUc = new ReconcileExternalInventoryUseCase(
                campaigns, orders, invGateway, mock(DeductChannelInventoryUseCase.class),
                diffs, metrics, ids, clock);

        try (ReconciliationScheduler nodeA = new ReconciliationScheduler(
                campaigns, audits, internalUc, paymentUc, externalUc, ids, clock);
             ReconciliationScheduler nodeB = new ReconciliationScheduler(
                     campaigns, audits, internalUc, paymentUc, externalUc, ids, clock)) {

            nodeA.runCampaignFinal();

            // c1 failed without blocking c2; c2 wrote durable FINAL:1002 checkpoint; worker had batch MDC traceId.
            assertThat(c2ExternalCalls.get()).isEqualTo(1);
            assertThat(observedWorkerTraceId.get()).startsWith("reconcile-final-");
            assertThat(MDC.get("traceId")).isNull();
            assertThat(audits.findByBizRefAndType("FINAL:1001", AuditEventType.RECONCILE_CHECKPOINT)).isEmpty();
            assertThat(audits.findByBizRefAndType("FINAL:1002", AuditEventType.RECONCILE_CHECKPOINT)).isPresent();

            // Node B shares the same durable audit table -> skips c2 cleanly instead of rerunning it!
            nodeB.runCampaignFinal();
            assertThat(c2ExternalCalls.get()).isEqualTo(1);

            // Daily T+1 checkpoint: once all campaigns succeed, second node skips T1:2026-11-30.
            AtomicInteger t1InvCalls = new AtomicInteger(0);
            when(invGateway.queryChannelDeductionLedger(anyLong(), anyString(), any(), any())).thenAnswer(inv -> {
                t1InvCalls.incrementAndGet();
                return List.of();
            });
            nodeA.runDailyT1();
            assertThat(audits.findByBizRefAndType("T1:2026-11-30", AuditEventType.RECONCILE_CHECKPOINT)).isPresent();
            int afterFirstT1 = t1InvCalls.get();
            assertThat(afterFirstT1).isEqualTo(2);
            nodeB.runDailyT1();
            assertThat(t1InvCalls.get()).isEqualTo(afterFirstT1);
        }
    }
}
