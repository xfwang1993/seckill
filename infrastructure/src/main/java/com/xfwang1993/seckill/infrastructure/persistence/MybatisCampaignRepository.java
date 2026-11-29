package com.xfwang1993.seckill.infrastructure.persistence;

import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.campaign.CampaignRepository;
import com.xfwang1993.seckill.domain.campaign.CampaignSku;
import com.xfwang1993.seckill.domain.shared.Money;
import com.xfwang1993.seckill.infrastructure.persistence.mapper.CampaignMapper;
import com.xfwang1993.seckill.infrastructure.persistence.po.SeckillPos;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * MyBatis-Plus {@link CampaignRepository} operating on {@code seckill_campaign} and {@code seckill_campaign_sku} (T020).
 */
public final class MybatisCampaignRepository implements CampaignRepository {

    private final CampaignMapper mapper;

    public MybatisCampaignRepository(CampaignMapper mapper) {
        this.mapper = Objects.requireNonNull(mapper);
    }

    @Override
    public void saveNew(Campaign campaign) {
        mapper.insert(toPo(campaign));
        for (CampaignSku sku : campaign.skus()) {
            mapper.insertSku(toSkuPo(sku));
        }
    }

    @Override
    public boolean replaceAllGuarded(Campaign updated, long expectedVersion, Instant lockCutoff) {
        int rows = mapper.updateGuarded(
                updated.campaignId(), updated.name(), updated.startTime(), updated.endTime(),
                updated.updatedAt(), expectedVersion, lockCutoff);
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
        return mapper.cancelGuarded(campaignId, canceledAt, expectedVersion, lockCutoff) == 1;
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
    public List<Campaign> findVisibleForCend(Instant serverNow) {
        return mapper.selectVisibleForCend(serverNow).stream()
                .map(po -> toDomain(po, findSkusByCampaignId(po.campaignId)))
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

    private static SeckillPos.CampaignPo toPo(Campaign c) {
        SeckillPos.CampaignPo po = new SeckillPos.CampaignPo();
        po.campaignId = c.campaignId();
        po.name = c.name();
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
