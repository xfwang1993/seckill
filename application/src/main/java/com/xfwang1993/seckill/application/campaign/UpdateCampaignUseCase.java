package com.xfwang1993.seckill.application.campaign;

import com.xfwang1993.seckill.application.port.CampaignCachePort;
import com.xfwang1993.seckill.application.port.DistributedLockPort;
import com.xfwang1993.seckill.application.port.InventorySystemPort;
import com.xfwang1993.seckill.application.port.TransactionTemplatePort;
import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.campaign.CampaignRepository;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Use case for ops full-replacement campaign update prior to the T-5m lock window (US15, FR-16, BR-3, AC-28, T110).
 * Serialized with {@link CancelCampaignUseCase} and T-5m pre-warm via campaign-level distributed lock
 * and guarded at DB write time by optimistic version, original {@code start_time > NOW + 5m},
 * and new {@code startTime >= NOW + 5m}.
 */
public final class UpdateCampaignUseCase {

    private static final Duration LOCK_WAIT = Duration.ofSeconds(3);
    private static final Duration LOCK_LEASE = Duration.ofSeconds(10);

    private final CampaignRepository campaignRepository;
    private final InventorySystemPort inventorySystemPort;
    private final DistributedLockPort distributedLockPort;
    private final CampaignCachePort campaignCachePort;
    private final TransactionTemplatePort transactionTemplate;
    private final Clock clock;

    public UpdateCampaignUseCase(
            CampaignRepository campaignRepository,
            InventorySystemPort inventorySystemPort,
            DistributedLockPort distributedLockPort,
            CampaignCachePort campaignCachePort,
            TransactionTemplatePort transactionTemplate,
            Clock clock) {
        this.campaignRepository = Objects.requireNonNull(campaignRepository);
        this.inventorySystemPort = Objects.requireNonNull(inventorySystemPort);
        this.distributedLockPort = Objects.requireNonNull(distributedLockPort);
        this.campaignCachePort = Objects.requireNonNull(campaignCachePort);
        this.transactionTemplate = Objects.requireNonNull(transactionTemplate);
        this.clock = Objects.requireNonNull(clock);
    }

    public record Command(
            long campaignId,
            String name,
            Instant startTime,
            Instant endTime,
            List<Campaign.SkuSpec> skus
    ) {
    }

    public Campaign execute(Command command) {
        if (command == null || command.campaignId() <= 0) {
            throw DomainException.invalidParameter("campaignId", "活动 ID 必须为正整数");
        }
        return distributedLockPort.executeWithCampaignLock(command.campaignId(), LOCK_WAIT, LOCK_LEASE, () -> {
            Instant preCheckNow = clock.instant();
            Campaign existing = campaignRepository.findById(command.campaignId())
                    .orElseThrow(() -> new DomainException(BusinessErrorCode.ACTIVITY_NOT_FOUND));

            Campaign preValidated = existing.replaceAll(
                    command.name(),
                    command.startTime(),
                    command.endTime(),
                    command.skus(),
                    preCheckNow
            );

            CreateCampaignUseCase.verifyAllSkusExist(inventorySystemPort, preValidated.skus());

            // T110: Re-evaluate both original T-5m lock window and new startTime lead time INSIDE the DB transaction
            // after external SKU RPC & connection acquisition.
            Campaign committed = transactionTemplate.executeInTransaction(() -> {
                Instant commitNow = clock.instant();
                if (existing.isLockedAt(commitNow)) {
                    throw DomainException.invalidState("活动已进入开始前 5 分钟锁定期或不可修改", existing.statusAt(commitNow).name());
                }
                Instant lockCutoff = commitNow.plus(Campaign.LOCK_LEAD_TIME);
                if (command.startTime().isBefore(lockCutoff)) {
                    throw DomainException.invalidParameter("startTime", "活动开始时间须不早于当前服务端时间 + 5 分钟");
                }
                Campaign updatedAtCommit = existing.replaceAll(
                        command.name(),
                        command.startTime(),
                        command.endTime(),
                        command.skus(),
                        commitNow
                );
                boolean replaced = campaignRepository.replaceAllGuarded(updatedAtCommit, existing.version(), lockCutoff);
                if (!replaced) {
                    throw DomainException.invalidState("活动已进入开始前 5 分钟锁定期或已被并发修改", existing.statusAt(commitNow).name());
                }
                return updatedAtCommit;
            });
            // Defensively clear any local Caffeine entry (pre-T-5m reads already bypass Caffeine per FR-3.5/F4).
            campaignCachePort.evictCampaignMetadata(command.campaignId());
            return committed;
        });
    }
}
