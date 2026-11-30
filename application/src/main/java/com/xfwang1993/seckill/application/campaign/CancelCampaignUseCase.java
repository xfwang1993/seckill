package com.xfwang1993.seckill.application.campaign;

import com.xfwang1993.seckill.application.port.CampaignCachePort;
import com.xfwang1993.seckill.application.port.DistributedLockPort;
import com.xfwang1993.seckill.application.port.TransactionTemplatePort;
import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.campaign.CampaignRepository;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/**
 * Use case for ops canceling a NOT_STARTED campaign before the T-5m lock window (US2, FR-2, BR-3, AC-14, T110).
 */
public final class CancelCampaignUseCase {

    private static final Duration LOCK_WAIT = Duration.ofSeconds(3);
    private static final Duration LOCK_LEASE = Duration.ofSeconds(10);

    private final CampaignRepository campaignRepository;
    private final DistributedLockPort distributedLockPort;
    private final CampaignCachePort campaignCachePort;
    private final TransactionTemplatePort transactionTemplate;
    private final Clock clock;

    public CancelCampaignUseCase(
            CampaignRepository campaignRepository,
            DistributedLockPort distributedLockPort,
            CampaignCachePort campaignCachePort,
            TransactionTemplatePort transactionTemplate,
            Clock clock) {
        this.campaignRepository = Objects.requireNonNull(campaignRepository);
        this.distributedLockPort = Objects.requireNonNull(distributedLockPort);
        this.campaignCachePort = Objects.requireNonNull(campaignCachePort);
        this.transactionTemplate = Objects.requireNonNull(transactionTemplate);
        this.clock = Objects.requireNonNull(clock);
    }

    public Campaign execute(long campaignId) {
        if (campaignId <= 0) {
            throw DomainException.invalidParameter("campaignId", "活动 ID 必须为正整数");
        }
        return distributedLockPort.executeWithCampaignLock(campaignId, LOCK_WAIT, LOCK_LEASE, () -> {
            Instant preCheckNow = clock.instant();
            Campaign existing = campaignRepository.findById(campaignId)
                    .orElseThrow(() -> new DomainException(BusinessErrorCode.ACTIVITY_NOT_FOUND));
            existing.ensureModifiableAt(preCheckNow, "仅允许在活动开始前 5 分钟之前取消未开始活动");

            // T110: Re-compute commit timestamp & T-5m lock cutoff INSIDE the DB transaction after acquiring connection.
            Campaign canceled = transactionTemplate.executeInTransaction(() -> {
                Instant commitNow = clock.instant();
                Campaign canceledAtCommit = existing.cancel(commitNow);
                Instant lockCutoff = commitNow.plus(Campaign.LOCK_LEAD_TIME);
                boolean updated = campaignRepository.cancelGuarded(campaignId, commitNow, existing.version(), lockCutoff);
                if (!updated) {
                    throw DomainException.invalidState("活动已进入开始前 5 分钟锁定期或不可取消", existing.statusAt(commitNow).name());
                }
                return canceledAtCommit;
            });
            // Defensively clear any local Caffeine entry (pre-T-5m reads already bypass Caffeine per FR-3.5/F4).
            campaignCachePort.evictCampaignMetadata(campaignId);
            return canceled;
        });
    }
}
