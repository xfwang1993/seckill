package com.xfwang1993.seckill.api.campaign;

import com.xfwang1993.seckill.api.common.ApiId;
import com.xfwang1993.seckill.application.campaign.CancelCampaignUseCase;
import com.xfwang1993.seckill.application.campaign.CreateCampaignUseCase;
import com.xfwang1993.seckill.application.campaign.QueryCampaignInventoryUseCase;
import com.xfwang1993.seckill.application.campaign.UpdateCampaignUseCase;
import com.xfwang1993.seckill.domain.shared.DomainException;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import java.time.Clock;
import java.util.List;

@RestController
@RequestMapping("/api/v1/ops/campaigns")
public final class OpsCampaignController {
    private final CreateCampaignUseCase create;
    private final UpdateCampaignUseCase update;
    private final CancelCampaignUseCase cancel;
    private final QueryCampaignInventoryUseCase inventory;
    private final Clock clock;

    public OpsCampaignController(CreateCampaignUseCase create, UpdateCampaignUseCase update, CancelCampaignUseCase cancel,
                                 QueryCampaignInventoryUseCase inventory, Clock clock) {
        this.create = create;
        this.update = update;
        this.cancel = cancel;
        this.inventory = inventory;
        this.clock = clock;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public OpsCampaignResponse create(
            @RequestHeader(name = "Idempotency-Key", required = false) String idempotencyKey,
            @Valid @RequestBody OpsCampaignUpsertRequest body) {
        var command = new CreateCampaignUseCase.Command(
                body.name(), body.startTime(), body.endTime(), body.skuSpecs(), idempotencyKey);
        return OpsCampaignResponse.from(create.execute(command), clock.instant());
    }

    @PutMapping("/{campaignId}")
    public OpsCampaignResponse update(@PathVariable String campaignId, @Valid @RequestBody OpsCampaignUpsertRequest body) {
        var command = new UpdateCampaignUseCase.Command(ApiId.parse(campaignId, "campaignId"), body.name(),
                body.startTime(), body.endTime(), body.skuSpecs());
        return OpsCampaignResponse.from(update.execute(command), clock.instant());
    }

    @PostMapping("/{campaignId}/cancel")
    public OpsCampaignResponse cancel(@PathVariable String campaignId) {
        return OpsCampaignResponse.from(cancel.execute(ApiId.parse(campaignId, "campaignId")), clock.instant());
    }

    public record InventoryResponse(String campaignId, QueryCampaignInventoryUseCase.InventorySnapshotView summary,
                                    List<QueryCampaignInventoryUseCase.SkuInventoryItemView> items) { }

    @GetMapping("/{campaignId}/inventory")
    public InventoryResponse inventory(@PathVariable String campaignId, @RequestParam(required = false) String skuId) {
        if (skuId != null && (skuId.isBlank() || skuId.length() > 64)) {
            throw DomainException.invalidParameter("skuId", "SKU ID 长度必须为 1 至 64");
        }
        var result = inventory.execute(ApiId.parse(campaignId, "campaignId"), skuId);
        return new InventoryResponse(Long.toString(result.campaignId()), result.summary(), result.items());
    }
}
