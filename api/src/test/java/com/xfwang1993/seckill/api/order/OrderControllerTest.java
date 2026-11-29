package com.xfwang1993.seckill.api.order;

import com.xfwang1993.seckill.api.common.ApiTestSupport;
import com.xfwang1993.seckill.api.common.AuthInterceptor;
import com.xfwang1993.seckill.application.order.CancelOrderUseCase;
import com.xfwang1993.seckill.application.order.GetOrCreatePaymentUseCase;
import com.xfwang1993.seckill.application.order.QueryOrderUseCase;
import com.xfwang1993.seckill.application.port.AuthPort;
import com.xfwang1993.seckill.domain.order.CancelReason;
import com.xfwang1993.seckill.domain.order.RefundStatus;
import com.xfwang1993.seckill.domain.order.SeckillOrder;
import com.xfwang1993.seckill.domain.order.SeckillOrderRepository;
import com.xfwang1993.seckill.domain.shared.Money;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;

import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class OrderControllerTest {
    private final SeckillOrderRepository orders = mock();
    private final GetOrCreatePaymentUseCase payments = mock();
    private final CancelOrderUseCase cancel = mock();
    private final MockMvc mvc = ApiTestSupport.http(new OrderController(new QueryOrderUseCase(orders), payments, cancel))
            .addInterceptors(new AuthInterceptor(cookie -> AuthPort.AuthResult.authenticated("u"))).build();

    private static SeckillOrder order(long orderId, String user) {
        return SeckillOrder.createPending(orderId, orderId, user, 2, "sku", Money.parse("2.11", "price"), Instant.EPOCH);
    }

    @Test
    void pagesContainAll45OrdersAndPreserveTieBreakOrder() throws Exception {
        List<SeckillOrder> sorted = IntStream.range(0, 45).mapToObj(i -> order(45 - i, "u")).toList();
        when(orders.countByUserId("u")).thenReturn(45L);
        when(orders.findPageByUserId(eq("u"), anyLong(), eq(20))).thenAnswer(invocation -> {
            int offset = Math.toIntExact(invocation.<Long>getArgument(1));
            return sorted.subList(offset, Math.min(offset + 20, 45));
        });
        for (int page = 1; page <= 4; page++) {
            var response = mvc.perform(get("/api/v1/orders").param("page", Integer.toString(page)).header("Cookie", "ok"))
                    .andExpect(status().isOk()).andExpect(jsonPath("$.total").value(45))
                    .andExpect(jsonPath("$.page").value(page)).andExpect(jsonPath("$.pageSize").value(20));
            int offset = (page - 1) * 20;
            int length = Math.min(20, Math.max(0, 45 - offset));
            response.andExpect(jsonPath("$.items.length()").value(length));
            for (int i = 0; i < length; i++) {
                response.andExpect(jsonPath("$.items[" + i + "].orderId").value(Long.toString(45 - offset - i)));
            }
        }
    }

    @Test
    void beyondLongRangePageReturnsTotalAndEmptyItemsWithoutFetchingRows() throws Exception {
        String page = "999999999999999999999999999";
        when(orders.countByUserId("u")).thenReturn(45L);
        var response = mvc.perform(get("/api/v1/orders").header("Cookie", "ok").param("page", page))
                .andExpect(status().isOk()).andExpect(jsonPath("$.total").value(45)).andExpect(jsonPath("$.items").isEmpty())
                .andReturn().getResponse().getContentAsString();
        org.assertj.core.api.Assertions.assertThat(response).contains("\"page\":" + page);
        verify(orders, never()).findPageByUserId(eq("u"), anyLong(), eq(20));
    }

    @Test
    void badPageAndOwnerIsolationUseContractErrors() throws Exception {
        for (String page : List.of("0", "2.4", "invalid")) {
            mvc.perform(get("/api/v1/orders").param("page", page).header("Cookie", "ok"))
                    .andExpect(status().isBadRequest()).andExpect(jsonPath("$.code").value("INVALID_PARAMETER"));
        }
        when(orders.findById(1)).thenReturn(Optional.of(order(1, "different")));
        mvc.perform(get("/api/v1/orders/1").header("Cookie", "ok")).andExpect(status().isForbidden())
                .andExpect(jsonPath("$.skuId").doesNotExist());
        mvc.perform(get("/api/v1/orders/2").header("Cookie", "ok")).andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("ORDER_NOT_FOUND"));
        mvc.perform(get("/api/v1/orders").param("page","invalid")).andExpect(status().isUnauthorized());
    }

    @Test
    void userPaymentAndCancelCommandsReturnOnlyThePublicOrderFields() throws Exception {
        when(payments.execute("u", 77)).thenReturn(new GetOrCreatePaymentUseCase.PaymentInfo(77, "pay-77",
                Instant.parse("2030-01-01T00:15:00Z")));
        when(cancel.cancelByUser("u", 77)).thenReturn(order(77, "u").withCanceled(CancelReason.USER_CANCEL, Instant.EPOCH));
        for (String action : List.of("payment", "cancel")) {
            mvc.perform(post("/api/v1/orders/77/" + action)).andExpect(status().isUnauthorized());
        }
        mvc.perform(post("/api/v1/orders/77/payment").header("Cookie", "ok")).andExpect(status().isOk())
                .andExpect(jsonPath("$.orderId").value("77")).andExpect(jsonPath("$.paymentId").value("pay-77"))
                .andExpect(jsonPath("$.payExpireTime").value("2030-01-01T00:15:00.000Z"));
        mvc.perform(post("/api/v1/orders/77/cancel").header("Cookie", "ok")).andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("CANCELED")).andExpect(jsonPath("$.cancelReason").value("USER_CANCEL"))
                .andExpect(jsonPath("$.redisSynced").doesNotExist());
    }

    @Test
    void detailIncludesCancelReasonAndRefundStatusWithoutInternalFields() throws Exception {
        SeckillOrder canceled = order(1, "u").withCanceled(CancelReason.USER_CANCEL, Instant.EPOCH.plusSeconds(9))
                .withRefundStatus(RefundStatus.REFUNDED, Instant.EPOCH.plusSeconds(20));
        when(orders.findById(1)).thenReturn(Optional.of(canceled));
        mvc.perform(get("/api/v1/orders/1").header("Cookie", "ok")).andExpect(status().isOk())
                .andExpect(jsonPath("$.cancelReason").value("USER_CANCEL"))
                .andExpect(jsonPath("$.refundStatus").value("REFUNDED")).andExpect(jsonPath("$.canceledAt").isString())
                .andExpect(jsonPath("$.activeKey").doesNotExist()).andExpect(jsonPath("$.userId").doesNotExist());
    }
}
