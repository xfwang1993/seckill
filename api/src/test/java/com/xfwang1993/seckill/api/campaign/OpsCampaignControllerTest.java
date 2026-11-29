package com.xfwang1993.seckill.api.campaign;

import com.xfwang1993.seckill.api.common.ApiTestSupport;
import com.xfwang1993.seckill.api.common.OpsAuthInterceptor;
import com.xfwang1993.seckill.application.campaign.CancelCampaignUseCase;
import com.xfwang1993.seckill.application.campaign.CreateCampaignUseCase;
import com.xfwang1993.seckill.application.campaign.QueryCampaignInventoryUseCase;
import com.xfwang1993.seckill.application.campaign.UpdateCampaignUseCase;
import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.shared.DomainException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class OpsCampaignControllerTest {
    private static final String BODY = """
            {"name":"promotion","startTime":"2030-01-01T01:00:00Z","endTime":"2030-01-01T03:00:00Z",
             "skus":[{"skuId":"sku-a","activityPrice":"10.20","totalStock":100}]}
            """;
    private static final String PATH = "/api/v1/ops/campaigns";
    private final Clock clock = Clock.fixed(Instant.parse("2030-01-01T00:00:00Z"), ZoneOffset.UTC);
    private final CreateCampaignUseCase create = mock();
    private final UpdateCampaignUseCase update = mock();
    private final CancelCampaignUseCase cancel = mock();
    private final QueryCampaignInventoryUseCase inventory = mock();
    private final MockMvc mvc = ApiTestSupport.http(new OpsCampaignController(create, update, cancel, inventory, clock))
            .addInterceptors(new OpsAuthInterceptor("ops-local")).build();

    @Test
    void createsWithStringPriceAndStringId() throws Exception {
        when(create.execute(any())).thenAnswer(invocation -> {
            CreateCampaignUseCase.Command cmd = invocation.getArgument(0);
            return Campaign.createNew(9_007_199_254_740_993L, cmd.name(), cmd.startTime(), cmd.endTime(),
                    cmd.skus(), clock.instant());
        });
        mvc.perform(post(PATH).header("Authorization", "Bearer ops-local")
                        .contentType(MediaType.APPLICATION_JSON).content(BODY))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.campaignId").value("9007199254740993"))
                .andExpect(jsonPath("$.status").value("NOT_STARTED"))
                .andExpect(jsonPath("$.skus[0].activityPrice").value("10.20"))
                .andExpect(jsonPath("$.skus[0].perUserLimit").value(1));
    }

    @Test
    void rejectsInvalidAndMissingPlatformCredentialsBeforeReadingBody() throws Exception {
        for (String auth : List.of("", "Bearer ops-other", "Bearer ops-local-extra")) {
            mvc.perform(post(PATH).header("Authorization", auth).contentType(MediaType.APPLICATION_JSON).content("{"))
                    .andExpect(status().isForbidden()).andExpect(jsonPath("$.code").value("FORBIDDEN"));
        }
        verifyNoInteractions(create);
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "101", "1.5", "\"3\""})
    void rejectsOutOfRangeAndNonintegerStock(String stock) throws Exception {
        assertBadRequest(BODY.replace("100}", stock + "}"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"10.20", "\"1.111\"", "\"0.00\"", "null", "\"-1\""})
    void rejectsNonStringOrInvalidPrice(String price) throws Exception {
        assertBadRequest(BODY.replace("\"10.20\"", price));
    }


    @Test
    void replacementRequiresOpsAndExposesVersionOrCurrentLockedState() throws Exception {
        var original = sampleCampaign();
        when(update.execute(any())).thenAnswer(invocation -> {
            UpdateCampaignUseCase.Command cmd = invocation.getArgument(0);
            return original.replaceAll(cmd.name(), cmd.startTime(), cmd.endTime(), cmd.skus(), clock.instant());
        }).thenThrow(DomainException.invalidState("活动已锁定", "IN_PROGRESS"));
        var path = PATH + "/1";
        mvc.perform(put(path).contentType(MediaType.APPLICATION_JSON).content(BODY)).andExpect(status().isForbidden());
        verifyNoInteractions(update);
        var replacement = put(path).header("Authorization", "Bearer ops-local").contentType(MediaType.APPLICATION_JSON)
                .content(BODY.replace("sku-a", "sku-b"));
        mvc.perform(replacement).andExpect(status().isOk())
                .andExpect(jsonPath("$.version").value(1)).andExpect(jsonPath("$.skus.length()").value(1))
                .andExpect(jsonPath("$.skus[0].skuId").value("sku-b"));
        mvc.perform(replacement).andExpect(status().isConflict()).andExpect(jsonPath("$.code").value("INVALID_STATE"))
                .andExpect(jsonPath("$.currentState").value("IN_PROGRESS"));
    }

    @Test
    void cancelAndInventoryUseProtectedOpsRoutes() throws Exception {
        when(cancel.execute(1)).thenReturn(sampleCampaign().cancel(clock.instant()));
        when(inventory.execute(1, "sku-a")).thenReturn(new QueryCampaignInventoryUseCase.Result(1,
                new QueryCampaignInventoryUseCase.InventorySnapshotView(10, 2, 3, 5),
                List.of(new QueryCampaignInventoryUseCase.SkuInventoryItemView("sku-a", 10, 2, 3, 5))));
        mvc.perform(post(PATH + "/1/cancel")).andExpect(status().isForbidden());
        mvc.perform(get(PATH + "/1/inventory")).andExpect(status().isForbidden());
        mvc.perform(post(PATH + "/1/cancel").header("Authorization", "Bearer ops-local")).andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("CANCELED"));
        mvc.perform(get(PATH + "/1/inventory").header("Authorization", "Bearer ops-local").param("skuId", "sku-a"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.campaignId").value("1"))
                .andExpect(jsonPath("$.summary.remainingStock").value(5)).andExpect(jsonPath("$.items[0].skuId").value("sku-a"));
    }

    private Campaign sampleCampaign() {
        Instant now = clock.instant();
        return Campaign.createNew(1, "sale", now.plusSeconds(1200), now.plusSeconds(10000),
                List.of(new Campaign.SkuSpec("sku-a", "1.00", 10)), now);
    }

    private void assertBadRequest(String body) throws Exception {
        mvc.perform(post(PATH).header("Authorization", "Bearer ops-local").contentType(MediaType.APPLICATION_JSON)
                        .content(body)).andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_PARAMETER"))
                .andExpect(jsonPath("$.details[0].field").isString());
        verifyNoInteractions(create);
    }
}
