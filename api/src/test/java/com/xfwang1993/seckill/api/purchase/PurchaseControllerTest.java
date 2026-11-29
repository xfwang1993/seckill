package com.xfwang1993.seckill.api.purchase;

import com.xfwang1993.seckill.api.common.ApiTestSupport;
import com.xfwang1993.seckill.api.common.AuthInterceptor;
import com.xfwang1993.seckill.application.port.AuthPort;
import com.xfwang1993.seckill.application.purchase.QueryPurchaseResultUseCase;
import com.xfwang1993.seckill.application.purchase.SubmitPurchaseUseCase;
import com.xfwang1993.seckill.domain.order.OrderStatus;
import com.xfwang1993.seckill.domain.purchase.PurchaseTicketView;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Instant;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class PurchaseControllerTest {
    private static final String SUBMIT_PATH = "/api/v1/campaigns/11/purchases";
    private final SubmitPurchaseUseCase submit = mock();
    private final QueryPurchaseResultUseCase tickets = mock();
    private final MockMvc mvc = ApiTestSupport.http(new PurchaseController(submit, tickets)).addInterceptors(
            new AuthInterceptor(cookie -> switch (cookie) {
                case "valid" -> AuthPort.AuthResult.authenticated("u");
                case "outage" -> throw new IllegalStateException("backend failure");
                default -> AuthPort.AuthResult.rejected("invalid");
            })).build();

    @Test
    void authRunsBeforeValidationAndNoTicketForInvalidInput() throws Exception {
        for (String cookie : new String[] {"", "invalid"}) {
            mvc.perform(post(SUBMIT_PATH).header("Cookie", cookie).contentType(MediaType.APPLICATION_JSON).content("{"))
                    .andExpect(status().isUnauthorized()).andExpect(jsonPath("$.ticketId").doesNotExist());
        }
        mvc.perform(post(SUBMIT_PATH).header("Cookie", "outage").contentType(MediaType.APPLICATION_JSON).content("{"))
                .andExpect(status().isServiceUnavailable()).andExpect(jsonPath("$.code").value("SYSTEM_BUSY"));
        mvc.perform(post(SUBMIT_PATH).header("Cookie", "valid").contentType(MediaType.APPLICATION_JSON).content("{\"skuId\":\"\"}"))
                .andExpect(status().isBadRequest()).andExpect(jsonPath("$.details[0].field").value("skuId"));
        verifyNoInteractions(submit, tickets);
    }

    @Test
    void queuesAcceptedAndDuplicateInProgressButReturns200ForCompletedDuplicate() throws Exception {
        when(submit.execute(any())).thenReturn(SubmitPurchaseUseCase.Result.accepted("30"),
                SubmitPurchaseUseCase.Result.duplicateQueued("30"),
                SubmitPurchaseUseCase.Result.duplicateFromBk("30", 303L, "pay", OrderStatus.PAID));
        var request = post(SUBMIT_PATH).contentType(MediaType.APPLICATION_JSON).content("{\"skuId\":\"sku\"}")
                .header("Cookie", "valid");
        mvc.perform(request).andExpect(status().isAccepted()).andExpect(jsonPath("$.duplicate").value(false));
        mvc.perform(request).andExpect(status().isAccepted()).andExpect(jsonPath("$.code").value("DUPLICATE_REQUEST"));
        mvc.perform(request).andExpect(status().isOk()).andExpect(jsonPath("$.orderId").value("303"))
                .andExpect(jsonPath("$.orderStatus").value("PAID"));
    }

    @Test
    void rateLimitRejectionCarriesTraceIdAndNoTicket() throws Exception {
        when(submit.execute(any())).thenThrow(new DomainException(BusinessErrorCode.TOO_MANY_REQUESTS));
        mvc.perform(post(SUBMIT_PATH).header("X-Trace-Id", "trace-09").header("Cookie", "valid")
                        .contentType(MediaType.APPLICATION_JSON).content("{\"skuId\":\"sku\"}"))
                .andExpect(status().isTooManyRequests()).andExpect(jsonPath("$.code").value("TOO_MANY_REQUESTS"))
                .andExpect(jsonPath("$.traceId").value("trace-09")).andExpect(jsonPath("$.ticketId").doesNotExist());
    }

    @Test
    void ticketResultSupportsSuccessAndFailuresAndChecksOwnership() throws Exception {
        Instant time = Instant.parse("2030-01-01T00:00:00.123456Z");
        when(tickets.execute("u", "30")).thenReturn(PurchaseTicketView.succeeded(30, "u", 11, "s", 303, "pay",
                OrderStatus.PAID, time, time));
        when(tickets.execute("u", "F1.signed.token")).thenReturn(PurchaseTicketView.failed("F1.signed.token", "u", 11,
                "s", BusinessErrorCode.OUT_OF_STOCK, null, time, time));
        when(tickets.execute("u", "31")).thenThrow(new DomainException(BusinessErrorCode.FORBIDDEN));
        mvc.perform(get("/api/v1/purchase-tickets/30").header("Cookie", "valid")).andExpect(status().isOk())
                .andExpect(jsonPath("$.orderStatus").value("PAID")).andExpect(jsonPath("$.userId").doesNotExist())
                .andExpect(jsonPath("$.createdAt").value("2030-01-01T00:00:00.123Z"));
        mvc.perform(get("/api/v1/purchase-tickets/F1.signed.token").header("Cookie", "valid")).andExpect(status().isOk())
                .andExpect(jsonPath("$.failCode").value("OUT_OF_STOCK"));
        mvc.perform(get("/api/v1/purchase-tickets/31").header("Cookie", "valid")).andExpect(status().isForbidden());
    }
}
