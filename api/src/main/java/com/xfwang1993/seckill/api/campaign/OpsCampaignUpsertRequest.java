package com.xfwang1993.seckill.api.campaign;

import com.xfwang1993.seckill.domain.campaign.Campaign;
import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

import java.time.Instant;
import java.util.List;

public record OpsCampaignUpsertRequest(
        @NotBlank @Size(max = 64) String name,
        @NotNull Instant startTime,
        @NotNull Instant endTime,
        @NotNull @Size(min = 1, max = 300) List<@NotNull @Valid Sku> skus) {

    public record Sku(
            @NotBlank @Size(max = 64) String skuId,
            @NotBlank @Pattern(regexp = "[0-9]+(\\.[0-9]{1,2})?") @DecimalMin(value = "0", inclusive = false)
            String activityPrice,
            @NotNull @Min(1) @Max(100) Integer totalStock) { }

    List<Campaign.SkuSpec> skuSpecs() {
        return skus.stream().map(sku -> new Campaign.SkuSpec(sku.skuId(), sku.activityPrice(), sku.totalStock())).toList();
    }
}
