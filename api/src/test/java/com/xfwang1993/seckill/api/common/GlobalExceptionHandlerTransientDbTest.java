package com.xfwang1993.seckill.api.common;

import com.xfwang1993.seckill.api.campaign.OpsCampaignController;
import com.xfwang1993.seckill.api.order.OrderController;
import com.xfwang1993.seckill.application.campaign.CancelCampaignUseCase;
import com.xfwang1993.seckill.application.campaign.CreateCampaignUseCase;
import com.xfwang1993.seckill.application.campaign.QueryCampaignInventoryUseCase;
import com.xfwang1993.seckill.application.campaign.UpdateCampaignUseCase;
import com.xfwang1993.seckill.application.order.CancelOrderUseCase;
import com.xfwang1993.seckill.application.order.GetOrCreatePaymentUseCase;
import com.xfwang1993.seckill.application.order.QueryOrderUseCase;
import com.xfwang1993.seckill.application.port.AuthPort;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import java.sql.SQLTransientConnectionException;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Verifies T109: transient DB failures map to retryable HTTP 503 business codes while unexpected bugs stay HTTP 500.
 */
class GlobalExceptionHandlerTransientDbTest {

    private static final String OPS_BODY = """
            {"name":"Promo","startTime":"2030-01-01T10:00:00Z","endTime":"2030-01-01T12:00:00Z",
             "skus":[{"skuId":"sku-1","activityPrice":"9.90","totalStock":10}]}""";

    @Test
    void userCancelMapsTransientDbFailureTo503SystemBusyAndKeepsUnexpectedBugAs500() throws Exception {
        CancelOrderUseCase cancel = mock();
        MockMvc mvc = ApiTestSupport.http(new OrderController(mock(QueryOrderUseCase.class), mock(GetOrCreatePaymentUseCase.class), cancel))
                .addInterceptors(new AuthInterceptor(c -> AuthPort.AuthResult.authenticated("u1")))
                .build();

        when(cancel.cancelByUser("u1", 10L))
                .thenThrow(new RuntimeException("pool timeout", new SQLTransientConnectionException("db down", "08001", 2003)));
        mvc.perform(post("/api/v1/orders/10/cancel").header("Cookie", "ok"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.code").value("SYSTEM_BUSY"))
                .andExpect(jsonPath("$.retryable").value(true));

        when(cancel.cancelByUser("u1", 11L)).thenThrow(new IllegalStateException("bug"));
        mvc.perform(post("/api/v1/orders/11/cancel").header("Cookie", "ok"))
                .andExpect(status().isInternalServerError());
    }

    @Test
    void opsCampaignWriteMapsTransientDbFailureTo503DependencyUnavailable() throws Exception {
        CreateCampaignUseCase create = mock();
        UpdateCampaignUseCase update = mock();
        CancelCampaignUseCase cancel = mock();
        MockMvc mvc = ApiTestSupport.http(new OpsCampaignController(
                        create, update, cancel, mock(QueryCampaignInventoryUseCase.class), java.time.Clock.systemUTC()))
                .addInterceptors(new OpsAuthInterceptor("ops-secret"))
                .build();

        RuntimeException dbErr = new RuntimeException("conn lost", new SQLTransientConnectionException("timeout", "HYT00", 1205));
        when(create.execute(any())).thenThrow(dbErr);
        when(update.execute(any())).thenThrow(dbErr);
        when(cancel.execute(eq(5L))).thenThrow(dbErr);

        mvc.perform(post("/api/v1/ops/campaigns")
                        .header("Authorization", "Bearer ops-secret")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(OPS_BODY))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.code").value("DEPENDENCY_UNAVAILABLE"))
                .andExpect(jsonPath("$.retryable").value(true));

        mvc.perform(put("/api/v1/ops/campaigns/5")
                        .header("Authorization", "Bearer ops-secret")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(OPS_BODY))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.code").value("DEPENDENCY_UNAVAILABLE"))
                .andExpect(jsonPath("$.retryable").value(true));

        mvc.perform(post("/api/v1/ops/campaigns/5/cancel")
                        .header("Authorization", "Bearer ops-secret"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.code").value("DEPENDENCY_UNAVAILABLE"))
                .andExpect(jsonPath("$.retryable").value(true));
    }
}
