package com.xfwang1993.seckill.domain.campaign;

import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;
import com.xfwang1993.seckill.domain.shared.FieldViolation;
import com.xfwang1993.seckill.domain.shared.Money;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Campaign aggregate root enforcing FR-1, FR-2, FR-16, BR-1, BR-2, BR-3, BR-5, and data-model.md §2.1.
 */
public final class Campaign {

    public static final int MAX_NAME_LENGTH = 64;
    public static final int MIN_SKU_COUNT = 1;
    public static final int MAX_SKU_COUNT = 300;
    public static final Duration LOCK_LEAD_TIME = Duration.ofMinutes(5);

    private final long campaignId;
    private final String name;
    private final Instant startTime;
    private final Instant endTime;
    private final boolean canceled;
    private final Instant canceledAt;
    private final long version;
    private final Instant createdAt;
    private final Instant updatedAt;
    private final List<CampaignSku> skus;
    private final Map<String, CampaignSku> skuById;

    public Campaign(
            long campaignId,
            String name,
            Instant startTime,
            Instant endTime,
            boolean canceled,
            Instant canceledAt,
            long version,
            Instant createdAt,
            Instant updatedAt,
            List<CampaignSku> skus) {
        if (campaignId <= 0) {
            throw DomainException.invalidParameter("campaignId", "活动 ID 必须为正整数");
        }
        if (name == null || name.isBlank() || name.length() > MAX_NAME_LENGTH) {
            throw DomainException.invalidParameter("name", "活动名称必填且长度须为 1..64");
        }
        Objects.requireNonNull(startTime, "startTime must not be null");
        Objects.requireNonNull(endTime, "endTime must not be null");
        if (!startTime.isBefore(endTime)) {
            throw DomainException.invalidParameter("endTime", "活动结束时间必须晚于开始时间");
        }
        if (version < 0) {
            throw new IllegalArgumentException("version must be >= 0");
        }
        Objects.requireNonNull(createdAt, "createdAt must not be null");
        Objects.requireNonNull(updatedAt, "updatedAt must not be null");
        if (skus == null || skus.size() < MIN_SKU_COUNT || skus.size() > MAX_SKU_COUNT) {
            throw DomainException.invalidParameter("skus", "活动 SKU 数量须为 1..300");
        }
        Map<String, CampaignSku> map = new LinkedHashMap<>();
        for (CampaignSku sku : skus) {
            Objects.requireNonNull(sku, "sku must not be null");
            if (map.put(sku.skuId(), sku) != null) {
                throw DomainException.invalidParameter("skus", "活动内存在重复 SKU: " + sku.skuId());
            }
        }
        this.campaignId = campaignId;
        this.name = name.trim();
        this.startTime = startTime;
        this.endTime = endTime;
        this.canceled = canceled;
        this.canceledAt = canceledAt;
        this.version = version;
        this.createdAt = createdAt;
        this.updatedAt = updatedAt;
        this.skus = Collections.unmodifiableList(List.copyOf(skus));
        this.skuById = Collections.unmodifiableMap(map);
    }

    /**
     * Input SKU specification used for campaign creation and full replacement (FR-1, FR-16).
     */
    public record SkuSpec(String skuId, String activityPrice, Integer totalStock) {
    }

    /**
     * Creates a new campaign after validating all FR-1 / BR-1 / BR-5 rules against server time.
     */
    public static Campaign createNew(
            long campaignId,
            String name,
            Instant startTime,
            Instant endTime,
            List<SkuSpec> skuSpecs,
            Instant serverNow) {
        List<CampaignSku> validatedSkus = validateAndBuildSkus(campaignId, name, startTime, endTime, skuSpecs, serverNow);
        return new Campaign(
                campaignId,
                name.trim(),
                startTime,
                endTime,
                false,
                null,
                0L,
                serverNow,
                serverNow,
                validatedSkus
        );
    }

    /**
     * Applies a full-replacement update before the T-5m lock window (FR-16, BR-3).
     */
    public Campaign replaceAll(
            String newName,
            Instant newStartTime,
            Instant newEndTime,
            List<SkuSpec> newSkuSpecs,
            Instant serverNow) {
        ensureModifiableAt(serverNow, "仅允许在活动开始前 5 分钟之前修改未开始活动");
        List<CampaignSku> validatedSkus = validateAndBuildSkus(campaignId, newName, newStartTime, newEndTime, newSkuSpecs, serverNow);
        return new Campaign(
                campaignId,
                newName.trim(),
                newStartTime,
                newEndTime,
                false,
                null,
                version + 1,
                createdAt,
                serverNow,
                validatedSkus
        );
    }

    /**
     * Cancels a NOT_STARTED campaign before the T-5m lock window (FR-2, BR-3).
     */
    public Campaign cancel(Instant serverNow) {
        ensureModifiableAt(serverNow, "仅允许在活动开始前 5 分钟之前取消未开始活动");
        return new Campaign(
                campaignId,
                name,
                startTime,
                endTime,
                true,
                serverNow,
                version + 1,
                createdAt,
                serverNow,
                skus
        );
    }

    /**
     * Computes derived campaign status from {@code canceled} and left-closed right-open window {@code [startTime, endTime)}.
     */
    public CampaignStatus statusAt(Instant serverNow) {
        Objects.requireNonNull(serverNow, "serverNow must not be null");
        if (canceled) {
            return CampaignStatus.CANCELED;
        }
        if (serverNow.isBefore(startTime)) {
            return CampaignStatus.NOT_STARTED;
        }
        if (serverNow.isBefore(endTime)) {
            return CampaignStatus.IN_PROGRESS;
        }
        return CampaignStatus.ENDED;
    }

    /**
     * Returns true once the campaign is canceled or within T-5m of {@code startTime} (immutable lock window, BR-3).
     */
    public boolean isLockedAt(Instant serverNow) {
        Objects.requireNonNull(serverNow, "serverNow must not be null");
        return canceled || !serverNow.isBefore(startTime.minus(LOCK_LEAD_TIME));
    }

    public boolean isVisibleInCendListAt(Instant serverNow) {
        CampaignStatus status = statusAt(serverNow);
        return status == CampaignStatus.NOT_STARTED || status == CampaignStatus.IN_PROGRESS;
    }

    public void ensureModifiableAt(Instant serverNow, String reason) {
        CampaignStatus status = statusAt(serverNow);
        if (canceled || status != CampaignStatus.NOT_STARTED || isLockedAt(serverNow)) {
            throw DomainException.invalidState(reason, status.name());
        }
    }

    private static List<CampaignSku> validateAndBuildSkus(
            long campaignId,
            String name,
            Instant startTime,
            Instant endTime,
            List<SkuSpec> skuSpecs,
            Instant serverNow) {
        Objects.requireNonNull(serverNow, "serverNow must not be null");
        List<FieldViolation> violations = new ArrayList<>();

        if (name == null || name.isBlank()) {
            violations.add(new FieldViolation("name", "活动名称不能为空"));
        } else if (name.trim().length() > MAX_NAME_LENGTH) {
            violations.add(new FieldViolation("name", "活动名称长度不能超过 64 个字符"));
        }

        if (startTime == null) {
            violations.add(new FieldViolation("startTime", "活动开始时间不能为空"));
        } else if (startTime.isBefore(serverNow.plus(LOCK_LEAD_TIME))) {
            violations.add(new FieldViolation("startTime", "活动开始时间须不早于当前服务端时间 + 5 分钟"));
        }

        if (endTime == null) {
            violations.add(new FieldViolation("endTime", "活动结束时间不能为空"));
        } else if (startTime != null && !endTime.isAfter(startTime)) {
            violations.add(new FieldViolation("endTime", "活动结束时间必须晚于开始时间"));
        }

        List<CampaignSku> built = new ArrayList<>();
        if (skuSpecs == null || skuSpecs.isEmpty()) {
            violations.add(new FieldViolation("skus", "活动至少包含 1 个 SKU"));
        } else if (skuSpecs.size() > MAX_SKU_COUNT) {
            violations.add(new FieldViolation("skus", "单场活动 SKU 数量不能超过 300 个"));
        } else {
            Set<String> seen = new HashSet<>();
            for (int i = 0; i < skuSpecs.size(); i++) {
                SkuSpec spec = skuSpecs.get(i);
                String prefix = "skus[" + i + "]";
                if (spec == null) {
                    violations.add(new FieldViolation(prefix, "SKU 配置不能为空"));
                    continue;
                }
                String skuId = spec.skuId() == null ? null : spec.skuId().trim();
                if (skuId == null || skuId.isEmpty() || skuId.length() > 64) {
                    violations.add(new FieldViolation(prefix + ".skuId", "SKU ID 必填且长度须为 1..64"));
                } else if (!seen.add(skuId)) {
                    violations.add(new FieldViolation(prefix + ".skuId", "同一活动内 SKU 不可重复: " + skuId));
                }

                Money price = null;
                try {
                    price = Money.parse(spec.activityPrice(), prefix + ".activityPrice");
                } catch (DomainException ex) {
                    violations.addAll(ex.details());
                }

                Integer stock = spec.totalStock();
                if (stock == null || stock < CampaignSku.MIN_TOTAL_STOCK || stock > CampaignSku.MAX_TOTAL_STOCK) {
                    violations.add(new FieldViolation(prefix + ".totalStock", "单 SKU 活动库存须为 1..100 的整数"));
                }

                if (skuId != null && !skuId.isEmpty() && skuId.length() <= 64 && price != null
                        && stock != null && stock >= CampaignSku.MIN_TOTAL_STOCK && stock <= CampaignSku.MAX_TOTAL_STOCK
                        && violations.isEmpty()) {
                    built.add(CampaignSku.createNew(campaignId, skuId, price, stock));
                }
            }
        }

        if (!violations.isEmpty()) {
            throw DomainException.invalidParameters(violations);
        }
        return built;
    }

    public long campaignId() {
        return campaignId;
    }

    public String name() {
        return name;
    }

    public Instant startTime() {
        return startTime;
    }

    public Instant endTime() {
        return endTime;
    }

    public boolean canceled() {
        return canceled;
    }

    public Instant canceledAt() {
        return canceledAt;
    }

    public long version() {
        return version;
    }

    public Instant createdAt() {
        return createdAt;
    }

    public Instant updatedAt() {
        return updatedAt;
    }

    public List<CampaignSku> skus() {
        return skus;
    }

    public Optional<CampaignSku> findSku(String skuId) {
        if (skuId == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(skuById.get(skuId));
    }

    public CampaignSku requireSku(String skuId) {
        return findSku(skuId).orElseThrow(() -> new DomainException(BusinessErrorCode.SKU_NOT_IN_ACTIVITY));
    }
}
