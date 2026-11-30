package com.xfwang1993.seckill.infrastructure.scheduler;

import com.xfwang1993.seckill.application.port.DistributedLockPort;
import com.xfwang1993.seckill.application.port.QuotaReservationPort;
import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.campaign.CampaignRepository;
import com.xfwang1993.seckill.domain.campaign.CampaignSku;
import com.xfwang1993.seckill.infrastructure.observability.MdcBatchSupport;
import net.javacrumbs.shedlock.spring.annotation.SchedulerLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * T-5m campaign stock pre-warm ShedLock job ({@code seckill_campaign_prewarm}, T032, F13).
 * Acquires campaign-level distributed lock {@code seckill:lock:ops:campaign:{campaignId}} to serialize
 * with ops update/cancel before warming up Redis stock via idempotent {@code stock_warmup.lua} ({@code SET NX}).
 */
public class CampaignPrewarmJob {

    private static final Logger log = LoggerFactory.getLogger(CampaignPrewarmJob.class);
    private static final Duration PREWARM_LOOKAHEAD = Duration.ofMinutes(6);
    private static final Duration POST_END_STOCK_TTL = Duration.ofHours(24);

    private final CampaignRepository campaignRepository;
    private final QuotaReservationPort quotaReservationPort;
    private final DistributedLockPort distributedLockPort;
    private final Clock clock;

    public CampaignPrewarmJob(
            CampaignRepository campaignRepository,
            QuotaReservationPort quotaReservationPort,
            DistributedLockPort distributedLockPort,
            Clock clock) {
        this.campaignRepository = Objects.requireNonNull(campaignRepository);
        this.quotaReservationPort = Objects.requireNonNull(quotaReservationPort);
        this.distributedLockPort = Objects.requireNonNull(distributedLockPort);
        this.clock = Objects.requireNonNull(clock);
    }

    @Scheduled(fixedDelay = 30_000L)
    @SchedulerLock(name = "seckill_campaign_prewarm", lockAtMostFor = "PT25S", lockAtLeastFor = "PT5S")
    public void run() {
        MdcBatchSupport.runInBatch("campaign-prewarm", () -> {
            Instant now = clock.instant();
            List<Campaign> candidates = campaignRepository.findPrewarmCandidates(now, now.plus(PREWARM_LOOKAHEAD));
            for (Campaign candidate : candidates) {
                try {
                    // T130: Skip already-warmed campaigns without acquiring distributed lock or issuing 300 Lua calls every 30s.
                    List<String> candidateSkuIds = candidate.skus().stream().map(CampaignSku::skuId).toList();
                    Map<String, Integer> existingStocks = quotaReservationPort.getCurrentStocks(candidate.campaignId(), candidateSkuIds);
                    if (existingStocks.size() >= candidateSkuIds.size()) {
                        continue;
                    }
                    distributedLockPort.executeWithCampaignLock(
                            candidate.campaignId(), Duration.ofSeconds(3), Duration.ofSeconds(10), () -> {
                                Campaign fresh = campaignRepository.findById(candidate.campaignId()).orElse(null);
                                if (fresh == null || fresh.canceled() || !fresh.isLockedAt(clock.instant())) {
                                    return null;
                                }
                                List<String> freshSkuIds = fresh.skus().stream().map(CampaignSku::skuId).toList();
                                Map<String, Integer> currentStocks = quotaReservationPort.getCurrentStocks(fresh.campaignId(), freshSkuIds);
                                Duration ttl = Duration.between(clock.instant(), fresh.endTime().plus(POST_END_STOCK_TTL));
                                if (ttl.isNegative() || ttl.isZero()) {
                                    ttl = POST_END_STOCK_TTL;
                                }
                                for (CampaignSku sku : fresh.skus()) {
                                    if (!currentStocks.containsKey(sku.skuId())) {
                                        quotaReservationPort.warmupStock(fresh.campaignId(), sku.skuId(), sku.remainingStock(), ttl);
                                    }
                                }
                                return null;
                            });
                } catch (RuntimeException ex) {
                    log.warn("event=campaign_prewarm_failed campaignId={}", candidate.campaignId(), ex);
                }
            }
        });
    }
}
