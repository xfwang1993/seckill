package com.xfwang1993.seckill.infrastructure.scheduler;

import com.xfwang1993.seckill.application.reconciliation.ReconcileExternalInventoryUseCase;
import com.xfwang1993.seckill.application.reconciliation.ReconcileInternalInventoryUseCase;
import com.xfwang1993.seckill.application.reconciliation.ReconcilePaymentUseCase;
import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.campaign.CampaignRepository;
import net.javacrumbs.shedlock.spring.annotation.SchedulerLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Isolated low-priority 3-domain reconciliation scheduler running L2 incremental (5m),
 * L3 campaign-final (end+30m), and T+1 daily (02:00) reconciliation under ShedLock (T085).
 */
public class ReconciliationScheduler implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(ReconciliationScheduler.class);

    private final CampaignRepository campaignRepository;
    private final ReconcileInternalInventoryUseCase internalUseCase;
    private final ReconcilePaymentUseCase paymentUseCase;
    private final ReconcileExternalInventoryUseCase externalUseCase;
    private final Clock clock;
    private final ExecutorService lowPriorityPool;
    private final Set<Long> finalizedCampaignIds = ConcurrentHashMap.newKeySet();

    public ReconciliationScheduler(
            CampaignRepository campaignRepository,
            ReconcileInternalInventoryUseCase internalUseCase,
            ReconcilePaymentUseCase paymentUseCase,
            ReconcileExternalInventoryUseCase externalUseCase,
            Clock clock) {
        this.campaignRepository = Objects.requireNonNull(campaignRepository);
        this.internalUseCase = Objects.requireNonNull(internalUseCase);
        this.paymentUseCase = Objects.requireNonNull(paymentUseCase);
        this.externalUseCase = Objects.requireNonNull(externalUseCase);
        this.clock = Objects.requireNonNull(clock);
        this.lowPriorityPool = Executors.newFixedThreadPool(2, r -> {
            Thread t = new Thread(r, "seckill-reconcile-worker");
            t.setDaemon(true);
            t.setPriority(Thread.MIN_PRIORITY);
            return t;
        });
    }

    @Scheduled(fixedDelay = 300_000L)
    @SchedulerLock(name = "seckill_reconcile_incremental", lockAtMostFor = "PT4M", lockAtLeastFor = "PT30S")
    public void runIncremental() {
        runOnWorker(() -> {
            String batchKey = "INC-" + clock.millis();
            int internalDiffs = internalUseCase.reconcileAll(batchKey);
            int paymentDiffs = paymentUseCase.reconcileIncremental(batchKey);
            int extDiffs = externalUseCase.reconcileIncremental(batchKey);
            log.info("event=reconcile_incremental_summary batchKey={} internalDiffs={} paymentDiffs={} externalDiffs={}",
                    batchKey, internalDiffs, paymentDiffs, extDiffs);
        });
    }

    @Scheduled(fixedDelay = 600_000L)
    @SchedulerLock(name = "seckill_reconcile_campaign_final", lockAtMostFor = "PT8M", lockAtLeastFor = "PT1M")
    public void runCampaignFinal() {
        runOnWorker(() -> {
            Instant now = clock.instant();
            for (Campaign campaign : campaignRepository.findEndedCampaignsBefore(now.minus(Duration.ofMinutes(30)))) {
                if (finalizedCampaignIds.contains(campaign.campaignId())) {
                    continue;
                }
                String batchKey = "FINAL-" + campaign.campaignId() + "-" + clock.millis();
                int d1 = internalUseCase.reconcileCampaign(campaign, batchKey);
                int d2 = paymentUseCase.reconcileBidirectional(
                        batchKey, campaign.campaignId(), campaign.startTime(), campaign.endTime().plus(Duration.ofHours(2)));
                int d3 = externalUseCase.reconcileCampaignLedger(
                        campaign, batchKey, campaign.startTime(), campaign.endTime().plus(Duration.ofHours(2)));
                finalizedCampaignIds.add(campaign.campaignId());
                log.info("event=reconcile_campaign_final_summary batchKey={} campaignId={} internal={} payment={} external={}",
                        batchKey, campaign.campaignId(), d1, d2, d3);
            }
        });
    }

    @Scheduled(cron = "0 0 2 * * *")
    @SchedulerLock(name = "seckill_reconcile_daily_t1", lockAtMostFor = "PT30M", lockAtLeastFor = "PT5M")
    public void runDailyT1() {
        runOnWorker(() -> {
            Instant now = clock.instant();
            Instant from = now.minus(Duration.ofHours(26));
            String batchKey = "T1-" + clock.millis();
            int d1 = internalUseCase.reconcileAll(batchKey);
            int d2 = paymentUseCase.reconcileBidirectional(batchKey, null, from, now);
            int d3 = 0;
            for (Campaign c : campaignRepository.findAll()) {
                d3 += externalUseCase.reconcileCampaignLedger(c, batchKey, from, now);
            }
            log.info("event=reconcile_daily_t1_summary batchKey={} internal={} payment={} external={}",
                    batchKey, d1, d2, d3);
        });
    }

    // The annotated call owns the distributed lease until its worker has actually finished.
    private void runOnWorker(Runnable work) {
        try {
            lowPriorityPool.submit(work).get();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Reconciliation interrupted", ex);
        } catch (java.util.concurrent.ExecutionException ex) {
            throw new IllegalStateException("Reconciliation failed", ex.getCause());
        }
    }

    @Override
    public void close() {
        lowPriorityPool.shutdownNow();
    }
}
