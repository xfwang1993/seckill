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
import com.xfwang1993.seckill.domain.shared.Money;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Use case for ops campaign creation with optional {@code Idempotency-Key} deduplication and commit-time
 * lead-time verification (US1, FR-1, AC-11, AC-13, T110, T121).
 */
public final class CreateCampaignUseCase {

    public static final int MAX_IDEMPOTENCY_KEY_LENGTH = 128;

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
            List<Campaign.SkuSpec> skus,
            String idempotencyKey
    ) {
        public Command(String name, Instant startTime, Instant endTime, List<Campaign.SkuSpec> skus) {
            this(name, startTime, endTime, skus, null);
        }
    }

    public Campaign execute(Command command) {
        if (command == null) {
            throw DomainException.invalidParameter("body", "请求体不能为空");
        }
        String normalizedKey = normalizeIdempotencyKey(command.idempotencyKey());
        String requestHash = null;

        if (normalizedKey != null) {
            // Fast-path idempotent replay lookup BEFORE lead-time check so retries crossing T-5m still return the original campaign.
            Optional<CampaignRepository.IdempotentCampaign> existingOpt = campaignRepository.findByIdempotencyKey(normalizedKey);
            requestHash = tryComputeRequestHash(command);
            if (existingOpt.isPresent()) {
                CampaignRepository.IdempotentCampaign existing = existingOpt.get();
                if (requestHash != null && requestHash.equals(existing.requestHash())) {
                    return existing.campaign();
                }
                throw DomainException.invalidState("相同幂等键的创建活动参数与原请求不一致", "IDEMPOTENCY_CONFLICT");
            }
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
        if (normalizedKey != null && requestHash == null) {
            requestHash = computeCanonicalHash(campaign);
        }

        verifyAllSkusExist(campaign.skus());

        final String finalKey = normalizedKey;
        final String finalHash = requestHash != null ? requestHash : computeCanonicalHash(campaign);
        Campaign persisted = transactionTemplate.executeInTransaction(() -> {
            // T110: Re-verify lead time inside DB transaction after external SKU RPC & connection acquisition.
            Instant commitNow = clock.instant();
            if (command.startTime().isBefore(commitNow.plus(Campaign.LOCK_LEAD_TIME))) {
                throw DomainException.invalidParameter("startTime", "活动开始时间须不早于当前服务端时间 + 5 分钟");
            }
            Campaign ready = Campaign.createNew(
                    campaignId,
                    command.name(),
                    command.startTime(),
                    command.endTime(),
                    command.skus(),
                    commitNow
            );
            if (finalKey == null) {
                campaignRepository.saveNew(ready);
                return ready;
            }
            CampaignRepository.IdempotentSaveResult saveResult =
                    campaignRepository.saveNewIdempotent(ready, finalKey, finalHash);
            return saveResult == CampaignRepository.IdempotentSaveResult.SAVED ? ready : null;
        });

        if (persisted != null) {
            return persisted;
        }
        // Concurrent retry hit uk_campaign_idempotency: load authoritative original and verify payload hash (T121).
        CampaignRepository.IdempotentCampaign winner = campaignRepository.findByIdempotencyKey(finalKey)
                .orElseThrow(() -> new DomainException(BusinessErrorCode.DEPENDENCY_UNAVAILABLE, "活动幂等状态查询失败，请重试"));
        if (finalHash.equals(winner.requestHash())) {
            return winner.campaign();
        }
        throw DomainException.invalidState("相同幂等键的创建活动参数与原请求不一致", "IDEMPOTENCY_CONFLICT");
    }

    private static String normalizeIdempotencyKey(String rawKey) {
        if (rawKey == null) {
            return null;
        }
        String trimmed = rawKey.trim();
        if (trimmed.isEmpty() || trimmed.length() > MAX_IDEMPOTENCY_KEY_LENGTH) {
            throw DomainException.invalidParameter("Idempotency-Key", "幂等键长度须为 1..128");
        }
        return trimmed;
    }

    private static String tryComputeRequestHash(Command command) {
        if (command.name() == null || command.startTime() == null || command.endTime() == null || command.skus() == null) {
            return null;
        }
        try {
            List<String> normalizedSkus = new ArrayList<>(command.skus().size());
            for (Campaign.SkuSpec spec : command.skus()) {
                if (spec == null || spec.skuId() == null || spec.activityPrice() == null || spec.totalStock() == null) {
                    return null;
                }
                String price = Money.parse(spec.activityPrice(), "activityPrice").toPlainString();
                normalizedSkus.add(spec.skuId().trim() + "|" + price + "|" + spec.totalStock());
            }
            normalizedSkus.sort(Comparator.naturalOrder());
            return sha256Hex(command.name().trim(), command.startTime(), command.endTime(), normalizedSkus);
        } catch (RuntimeException ex) {
            return null;
        }
    }

    private static String computeCanonicalHash(Campaign campaign) {
        List<String> normalizedSkus = campaign.skus().stream()
                .map(s -> s.skuId() + "|" + s.activityPrice().toPlainString() + "|" + s.totalStock())
                .sorted()
                .toList();
        return sha256Hex(campaign.name(), campaign.startTime(), campaign.endTime(), normalizedSkus);
    }

    private static String sha256Hex(String name, Instant startTime, Instant endTime, List<String> sortedSkuTokens) {
        StringBuilder sb = new StringBuilder(256);
        sb.append(name.length()).append(':').append(name)
                .append('|').append(startTime.toEpochMilli())
                .append('|').append(endTime.toEpochMilli());
        for (String token : sortedSkuTokens) {
            sb.append('|').append(token.length()).append(':').append(token);
        }
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(sb.toString().getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 unavailable", ex);
        }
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
