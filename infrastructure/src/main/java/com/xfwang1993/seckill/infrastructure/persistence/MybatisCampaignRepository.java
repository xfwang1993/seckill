package com.xfwang1993.seckill.infrastructure.persistence;

import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.campaign.CampaignRepository;
import com.xfwang1993.seckill.domain.campaign.CampaignSku;
import com.xfwang1993.seckill.domain.shared.Money;
import com.xfwang1993.seckill.infrastructure.persistence.mapper.CampaignMapper;
import com.xfwang1993.seckill.infrastructure.persistence.po.SeckillPos;
import org.springframework.dao.DuplicateKeyException;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * MyBatis-Plus {@link CampaignRepository} operating on {@code seckill_campaign} and {@code seckill_campaign_sku}
 * (T020, T110, T120, T121).
 */
public final class MybatisCampaignRepository implements CampaignRepository {

    private final CampaignMapper mapper;
    private final boolean enforceDbClock;

    public MybatisCampaignRepository(CampaignMapper mapper, Clock clock) {
        this.mapper = Objects.requireNonNull(mapper);
        this.enforceDbClock = Clock.systemUTC().equals(clock);
    }

    @Override
    public void saveNew(Campaign campaign) {
        mapper.insert(toPo(campaign, null, null));
        for (CampaignSku sku : campaign.skus()) {
            mapper.insertSku(toSkuPo(sku));
        }
    }

    @Override
    public Optional<IdempotentCampaign> findByIdempotencyKey(String idempotencyKey) {
        SeckillPos.CampaignPo po = mapper.selectByIdempotencyKey(idempotencyKey);
        if (po == null) {
            return Optional.empty();
        }
        List<CampaignSku> skus = findSkusByCampaignId(po.campaignId);
        return Optional.of(new IdempotentCampaign(toDomain(po, skus), po.idempotencyHash));
    }

    @Override
    public IdempotentSaveResult saveNewIdempotent(Campaign campaign, String idempotencyKey, String requestHash) {
        try {
            mapper.insert(toPo(campaign, idempotencyKey, requestHash));
        } catch (DuplicateKeyException ex) {
            String message = String.valueOf(ex.getMostSpecificCause().getMessage());
            if (message.contains("uk_campaign_idempotency")) {
                return IdempotentSaveResult.DUPLICATE_KEY;
            }
            throw ex;
        }
        for (CampaignSku sku : campaign.skus()) {
            mapper.insertSku(toSkuPo(sku));
        }
        return IdempotentSaveResult.SAVED;
    }

    @Override
    public boolean replaceAllGuarded(Campaign updated, long expectedVersion, Instant lockCutoff) {
        int rows = mapper.updateGuarded(
                updated.campaignId(), updated.name(), updated.startTime(), updated.endTime(),
                updated.updatedAt(), expectedVersion, lockCutoff, enforceDbClock);
        if (rows != 1) {
            return false;
        }
        mapper.deleteSkusByCampaignId(updated.campaignId());
        for (CampaignSku sku : updated.skus()) {
            mapper.insertSku(toSkuPo(sku));
        }
        return true;
    }

    @Override
    public boolean cancelGuarded(long campaignId, Instant canceledAt, long expectedVersion, Instant lockCutoff) {
        return mapper.cancelGuarded(campaignId, canceledAt, expectedVersion, lockCutoff, enforceDbClock) == 1;
    }

    @Override
    public Optional<Campaign> findById(long campaignId) {
        SeckillPos.CampaignPo po = mapper.selectById(campaignId);
        if (po == null) {
            return Optional.empty();
        }
        List<CampaignSku> skus = findSkusByCampaignId(campaignId);
        return Optional.of(toDomain(po, skus));
    }

    @Override
    public boolean existsById(long campaignId) {
        return mapper.existsCampaignById(campaignId) > 0;
    }

    @Override
    public List<Campaign> findVisibleForCend(Instant serverNow) {
        return mapper.selectVisibleForCend(serverNow).stream()
                .map(po -> toDomain(po, findSkusByCampaignId(po.campaignId)))
                .toList();
    }

    @Override
    public List<CampaignSummary> findVisibleSummariesForCend(Instant serverNow) {
        // T120: Single-query projection without loading SKU rows.
        return mapper.selectVisibleForCend(serverNow).stream()
                .map(po -> new CampaignSummary(
                        po.campaignId, po.name, po.startTime, po.endTime, Boolean.TRUE.equals(po.canceled)))
                .toList();
    }

    @Override
    public List<Campaign> findPrewarmCandidates(Instant serverNow, Instant startTimeCutoff) {
        return mapper.selectPrewarmCandidates(serverNow, startTimeCutoff).stream()
                .map(po -> toDomain(po, findSkusByCampaignId(po.campaignId)))
                .toList();
    }

    @Override
    public List<Campaign> findEndedCampaignsBefore(Instant endedBefore) {
        return mapper.selectEndedBefore(endedBefore).stream()
                .map(po -> toDomain(po, findSkusByCampaignId(po.campaignId)))
                .toList();
    }

    @Override
    public List<Campaign> findEndedCampaignsBefore(Instant endedBefore, long afterCampaignId, int limit) {
        return mapper.selectEndedBeforePaged(endedBefore, afterCampaignId, limit).stream()
                .map(po -> toDomain(po, findSkusByCampaignId(po.campaignId)))
                .toList();
    }

    @Override
    public List<Campaign> findCampaignsActiveOrEndedSince(Instant endedAfter) {
        return mapper.selectActiveOrEndedSince(endedAfter).stream()
                .map(po -> toDomain(po, findSkusByCampaignId(po.campaignId)))
                .toList();
    }

    @Override
    public List<Campaign> findAll() {
        return mapper.selectList(null).stream()
                .map(po -> toDomain(po, findSkusByCampaignId(po.campaignId)))
                .toList();
    }

    @Override
    public Optional<CampaignSku> findSku(long campaignId, String skuId) {
        SeckillPos.CampaignSkuPo po = mapper.selectSku(campaignId, skuId);
        return po == null ? Optional.empty() : Optional.of(toSkuDomain(po));
    }

    @Override
    public List<CampaignSku> findSkusByCampaignId(long campaignId) {
        return mapper.selectSkusByCampaignId(campaignId).stream().map(MybatisCampaignRepository::toSkuDomain).toList();
    }

    @Override
    public boolean deductOneStock(long campaignId, String skuId) {
        return mapper.deductOneStock(campaignId, skuId) == 1;
    }

    @Override
    public boolean confirmPaidStock(long campaignId, String skuId) {
        return mapper.confirmPaidStock(campaignId, skuId) == 1;
    }

    @Override
    public boolean restoreOneStock(long campaignId, String skuId) {
        return mapper.restoreOneStock(campaignId, skuId) == 1;
    }

    @Override
    public boolean incrementExternalDeductedStock(long campaignId, String skuId) {
        return mapper.incrementExternalDeductedStock(campaignId, skuId) == 1;
    }

    @Override
    public void lockSkuRow(long campaignId, String skuId) {
        mapper.lockSkuRow(campaignId, skuId);
    }

    private static SeckillPos.CampaignPo toPo(Campaign c, String idempotencyKey, String idempotencyHash) {
        SeckillPos.CampaignPo po = new SeckillPos.CampaignPo();
        po.campaignId = c.campaignId();
        po.name = c.name();
        po.idempotencyKey = idempotencyKey;
        po.idempotencyHash = idempotencyHash;
        po.startTime = c.startTime();
        po.endTime = c.endTime();
        po.canceled = c.canceled();
        po.canceledAt = c.canceledAt();
        po.version = c.version();
        po.createdAt = c.createdAt();
        po.updatedAt = c.updatedAt();
        return po;
    }

    private static SeckillPos.CampaignSkuPo toSkuPo(CampaignSku s) {
        SeckillPos.CampaignSkuPo po = new SeckillPos.CampaignSkuPo();
        po.campaignId = s.campaignId();
        po.skuId = s.skuId();
        po.activityPrice = s.activityPrice().amount();
        po.perUserLimit = s.perUserLimit();
        po.totalStock = s.totalStock();
        po.remainingStock = s.remainingStock();
        po.pendingStock = s.pendingStock();
        po.soldStock = s.soldStock();
        po.externalDeductedStock = s.externalDeductedStock();
        po.version = s.version();
        return po;
    }

    private static Campaign toDomain(SeckillPos.CampaignPo po, List<CampaignSku> skus) {
        return new Campaign(
                po.campaignId, po.name, po.startTime, po.endTime,
                Boolean.TRUE.equals(po.canceled), po.canceledAt,
                po.version == null ? 0L : po.version, po.createdAt, po.updatedAt, skus
        );
    }

    private static CampaignSku toSkuDomain(SeckillPos.CampaignSkuPo po) {
        return new CampaignSku(
                po.campaignId, po.skuId, Money.ofUnchecked(po.activityPrice),
                po.perUserLimit, po.totalStock, po.remainingStock, po.pendingStock,
                po.soldStock, po.externalDeductedStock, po.version == null ? 0L : po.version
        );
    }
}
