package com.xfwang1993.seckill.application.campaign;

import com.xfwang1993.seckill.application.port.InventorySystemPort;
import com.xfwang1993.seckill.application.port.TransactionTemplatePort;
import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.campaign.CampaignRepository;
import com.xfwang1993.seckill.domain.campaign.CampaignSku;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;
import com.xfwang1993.seckill.domain.shared.FieldViolation;
import com.xfwang1993.seckill.domain.shared.IdGenerator;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Use case for ops campaign creation (US1, FR-1, AC-11, AC-13).
 */
public final class CreateCampaignUseCase {

    private final CampaignRepository campaignRepository;
    private final InventorySystemPort inventorySystemPort;
    private final TransactionTemplatePort transactionTemplate;
    private final IdGenerator idGenerator;
    private final Clock clock;

    public CreateCampaignUseCase(
            CampaignRepository campaignRepository,
            InventorySystemPort inventorySystemPort,
            TransactionTemplatePort transactionTemplate,
            IdGenerator idGenerator,
            Clock clock) {
        this.campaignRepository = Objects.requireNonNull(campaignRepository);
        this.inventorySystemPort = Objects.requireNonNull(inventorySystemPort);
        this.transactionTemplate = Objects.requireNonNull(transactionTemplate);
        this.idGenerator = Objects.requireNonNull(idGenerator);
        this.clock = Objects.requireNonNull(clock);
    }

    public record Command(
            String name,
            Instant startTime,
            Instant endTime,
            List<Campaign.SkuSpec> skus
    ) {
    }

    public Campaign execute(Command command) {
        if (command == null) {
            throw DomainException.invalidParameter("body", "请求体不能为空");
        }
        Instant now = clock.instant();
        long campaignId = idGenerator.nextId();
        Campaign campaign = Campaign.createNew(
                campaignId,
                command.name(),
                command.startTime(),
                command.endTime(),
                command.skus(),
                now
        );

        verifyAllSkusExist(campaign.skus());

        transactionTemplate.executeInTransactionWithoutResult(() -> campaignRepository.saveNew(campaign));
        return campaign;
    }

    static void verifyAllSkusExist(InventorySystemPort inventorySystemPort, List<CampaignSku> skus) {
        List<String> skuIds = skus.stream().map(CampaignSku::skuId).toList();
        Map<String, InventorySystemPort.SkuDisplayInfo> infoMap;
        try {
            infoMap = inventorySystemPort.batchGetSkuInfo(skuIds);
        } catch (DomainException ex) {
            if (ex.errorCode() == BusinessErrorCode.DEPENDENCY_UNAVAILABLE) {
                throw ex;
            }
            throw new DomainException(BusinessErrorCode.DEPENDENCY_UNAVAILABLE, "外部商品和库存系统不可用，无法校验 SKU 存在性", ex);
        } catch (RuntimeException ex) {
            throw new DomainException(BusinessErrorCode.DEPENDENCY_UNAVAILABLE, "外部商品和库存系统不可用，无法校验 SKU 存在性", ex);
        }

        List<FieldViolation> missing = new ArrayList<>();
        for (int i = 0; i < skus.size(); i++) {
            String skuId = skus.get(i).skuId();
            InventorySystemPort.SkuDisplayInfo info = infoMap == null ? null : infoMap.get(skuId);
            if (info == null || !info.exists()) {
                missing.add(new FieldViolation("skus[" + i + "].skuId", "SKU 在外部商品系统中不存在: " + skuId));
            }
        }
        if (!missing.isEmpty()) {
            throw DomainException.invalidParameters(missing);
        }
    }

    private void verifyAllSkusExist(List<CampaignSku> skus) {
        verifyAllSkusExist(inventorySystemPort, skus);
    }
}
