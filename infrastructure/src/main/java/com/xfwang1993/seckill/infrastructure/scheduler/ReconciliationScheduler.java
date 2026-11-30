package com.xfwang1993.seckill.infrastructure.scheduler;

import com.xfwang1993.seckill.application.reconciliation.ReconcileExternalInventoryUseCase;
import com.xfwang1993.seckill.application.reconciliation.ReconcileInternalInventoryUseCase;
import com.xfwang1993.seckill.application.reconciliation.ReconcilePaymentUseCase;
import com.xfwang1993.seckill.domain.audit.AuditEvent;
import com.xfwang1993.seckill.domain.audit.AuditEventRepository;
import com.xfwang1993.seckill.domain.audit.AuditEventType;
import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.campaign.CampaignRepository;
import com.xfwang1993.seckill.domain.shared.IdGenerator;
import net.javacrumbs.shedlock.spring.annotation.SchedulerLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.scheduling.annotation.Scheduled;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Isolated low-priority 3-domain reconciliation scheduler running L2 incremental (5m),
 * L3 campaign-final (end+30m), and T+1 daily (02:00 UTC) reconciliation under ShedLock
 * with cross-node durable checkpoints (zero extra tables), scoped/paginated scans,
 * per-campaign exception isolation, MDC batch propagation, and graceful pool shutdown
 * (T085, T118, T122, T131).
 */
public class ReconciliationScheduler implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(ReconciliationScheduler.class);
    private static final String CHECKPOINT_SKU = "__checkpoint__";
    private static final String CHECKPOINT_SOURCE = "RECONCILE_SCHEDULER";
    private static final Duration L2_ACTIVE_WINDOW = Duration.ofHours(24);
    private static final Duration T1_END_GRACE = Duration.ofMinutes(2);
    private static final int CAMPAIGN_PAGE_SIZE = 50;
    private static final int MAX_CAMPAIGN_PAGES = 200;

    private final CampaignRepository campaignRepository;
    private final AuditEventRepository auditEventRepository;
    private final ReconcileInternalInventoryUseCase internalUseCase;
    private final ReconcilePaymentUseCase paymentUseCase;
    private final ReconcileExternalInventoryUseCase externalUseCase;
    private final IdGenerator idGenerator;
    private final Clock clock;
    private final ExecutorService lowPriorityPool;

    public ReconciliationScheduler(
            CampaignRepository campaignRepository,
            AuditEventRepository auditEventRepository,
            ReconcileInternalInventoryUseCase internalUseCase,
            ReconcilePaymentUseCase paymentUseCase,
            ReconcileExternalInventoryUseCase externalUseCase,
            IdGenerator idGenerator,
            Clock clock) {
        this.campaignRepository = Objects.requireNonNull(campaignRepository);
        this.auditEventRepository = Objects.requireNonNull(auditEventRepository);
        this.internalUseCase = Objects.requireNonNull(internalUseCase);
        this.paymentUseCase = Objects.requireNonNull(paymentUseCase);
        this.externalUseCase = Objects.requireNonNull(externalUseCase);
        this.idGenerator = Objects.requireNonNull(idGenerator);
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
        runOnWorker("reconcile-inc", () -> {
            Instant now = clock.instant();
            String batchKey = "INC-" + now.toEpochMilli();
            // T118: Scope L2 internal scan to active or recently ended campaigns instead of scanning all historical campaigns.
            int internalDiffs = internalUseCase.reconcileActiveOrRecent(batchKey, now.minus(L2_ACTIVE_WINDOW));
            int paymentDiffs = paymentUseCase.reconcileIncremental(batchKey);
            int extDiffs = externalUseCase.reconcileIncremental(batchKey);
            log.info("event=reconcile_incremental_summary batchKey={} internalDiffs={} paymentDiffs={} externalDiffs={}",
                    batchKey, internalDiffs, paymentDiffs, extDiffs);
        });
    }

    @Scheduled(fixedDelay = 600_000L)
    @SchedulerLock(name = "seckill_reconcile_campaign_final", lockAtMostFor = "PT8M", lockAtLeastFor = "PT1M")
    public void runCampaignFinal() {
        runOnWorker("reconcile-final", () -> {
            Instant now = clock.instant();
            Instant endedBefore = now.minus(Duration.ofMinutes(30));
            long afterCampaignId = 0L;
            for (int pageIdx = 0; pageIdx < MAX_CAMPAIGN_PAGES; pageIdx++) {
                List<Campaign> page = campaignRepository.findEndedCampaignsBefore(endedBefore, afterCampaignId, CAMPAIGN_PAGE_SIZE);
                if (page.isEmpty()) {
                    break;
                }
                for (Campaign campaign : page) {
                    String checkpointKey = "FINAL:" + campaign.campaignId();
                    if (isCheckpointCompleted(checkpointKey)) {
                        continue;
                    }
                    String batchKey = "FINAL-" + campaign.campaignId() + "-" + clock.millis();
                    try {
                        int d1 = internalUseCase.reconcileCampaign(campaign, batchKey);
                        int d2 = paymentUseCase.reconcileBidirectional(
                                batchKey, campaign.campaignId(), campaign.startTime(), campaign.endTime().plus(Duration.ofHours(2)));
                        int d3 = externalUseCase.reconcileCampaignLedger(
                                campaign, batchKey, campaign.startTime(), campaign.endTime().plus(Duration.ofHours(2)));
                        saveCheckpoint(campaign.campaignId(), checkpointKey, batchKey, clock.instant());
                        log.info("event=reconcile_campaign_final_summary batchKey={} campaignId={} internal={} payment={} external={}",
                                batchKey, campaign.campaignId(), d1, d2, d3);
                    } catch (RuntimeException ex) {
                        // T131: Isolate single campaign failure so remaining ended campaigns still reconcile.
                        log.warn("event=reconcile_campaign_final_failed batchKey={} campaignId={}",
                                batchKey, campaign.campaignId(), ex);
                    }
                }
                if (page.size() < CAMPAIGN_PAGE_SIZE) {
                    break;
                }
                afterCampaignId = page.getLast().campaignId();
            }
        });
    }

    @Scheduled(cron = "0 0 2 * * *", zone = "UTC")
    @SchedulerLock(name = "seckill_reconcile_daily_t1", lockAtMostFor = "PT30M", lockAtLeastFor = "PT5M")
    public void runDailyT1() {
        runOnWorker("reconcile-t1", () -> {
            Instant now = clock.instant();
            String utcDate = LocalDate.ofInstant(now, ZoneOffset.UTC).toString();
            String checkpointKey = "T1:" + utcDate;
            if (isCheckpointCompleted(checkpointKey)) {
                log.info("event=reconcile_daily_t1_already_completed date={}", utcDate);
                return;
            }
            // T131: End-of-window grace margin prevents boundary races with in-flight callbacks/deductions.
            Instant end = now.minus(T1_END_GRACE);
            Instant from = end.minus(Duration.ofHours(26));
            String batchKey = "T1-" + utcDate + "-" + now.toEpochMilli();

            int d1 = 0;
            int d3 = 0;
            boolean anyCampaignFailed = false;
            List<Campaign> scopedCampaigns = campaignRepository.findCampaignsActiveOrEndedSince(from);
            for (Campaign c : scopedCampaigns) {
                try {
                    d1 += internalUseCase.reconcileCampaign(c, batchKey);
                    d3 += externalUseCase.reconcileCampaignLedger(c, batchKey, from, end);
                } catch (RuntimeException ex) {
                    anyCampaignFailed = true;
                    log.warn("event=reconcile_daily_t1_campaign_failed batchKey={} campaignId={}",
                            batchKey, c.campaignId(), ex);
                }
            }
            int d2 = paymentUseCase.reconcileBidirectional(batchKey, null, from, end);
            if (!anyCampaignFailed) {
                saveCheckpoint(1L, checkpointKey, batchKey, clock.instant());
            }
            log.info("event=reconcile_daily_t1_summary batchKey={} date={} campaigns={} internal={} payment={} external={}",
                    batchKey, utcDate, scopedCampaigns.size(), d1, d2, d3);
        });
    }

    private boolean isCheckpointCompleted(String checkpointKey) {
        return auditEventRepository.findByBizRefAndType(checkpointKey, AuditEventType.RECONCILE_CHECKPOINT).isPresent();
    }

    private void saveCheckpoint(long campaignId, String checkpointKey, String batchKey, Instant occurredAt) {
        auditEventRepository.saveIgnore(new AuditEvent(
                idGenerator.nextId(),
                Math.max(1L, campaignId),
                CHECKPOINT_SKU,
                0L,
                "system",
                AuditEventType.RECONCILE_CHECKPOINT,
                0,
                checkpointKey,
                batchKey,
                CHECKPOINT_SOURCE,
                occurredAt
        ));
    }

    // The annotated call owns the distributed lease until its worker has actually finished, propagating batch MDC (T122).
    private void runOnWorker(String batchPrefix, Runnable work) {
        String traceId = batchPrefix + "-" + UUID.randomUUID().toString().replace("-", "").substring(0, 16);
        String spanId = UUID.randomUUID().toString().replace("-", "").substring(0, 16);
        Map<String, String> previous = MDC.getCopyOfContextMap();
        MDC.put("traceId", traceId);
        MDC.put("spanId", spanId);
        Map<String, String> propagated = MDC.getCopyOfContextMap();
        try {
            lowPriorityPool.submit(() -> {
                Map<String, String> workerPrev = MDC.getCopyOfContextMap();
                try {
                    if (propagated != null) {
                        MDC.setContextMap(propagated);
                    }
                    work.run();
                } finally {
                    restoreMdc(workerPrev);
                }
            }).get();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Reconciliation interrupted", ex);
        } catch (java.util.concurrent.ExecutionException ex) {
            throw new IllegalStateException("Reconciliation failed", ex.getCause());
        } finally {
            restoreMdc(previous);
        }
    }

    private static void restoreMdc(Map<String, String> previous) {
        if (previous == null || previous.isEmpty()) {
            MDC.clear();
        } else {
            MDC.setContextMap(previous);
        }
    }

    @Override
    public void close() {
        lowPriorityPool.shutdown();
        try {
            if (!lowPriorityPool.awaitTermination(15, TimeUnit.SECONDS)) {
                lowPriorityPool.shutdownNow();
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            lowPriorityPool.shutdownNow();
        }
    }
}
