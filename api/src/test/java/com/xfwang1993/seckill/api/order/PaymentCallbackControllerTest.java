package com.xfwang1993.seckill.api.order;

import com.xfwang1993.seckill.api.common.ApiTestSupport;
import com.xfwang1993.seckill.application.order.HandlePaymentNotificationUseCase;
import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;
import jakarta.validation.Validation;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class PaymentCallbackControllerTest {
    private static final String SECRET = "test-payment-signing-secret";
    private static final String TIMESTAMP = "1748764800";
    private static final String BODY = """
            {"paymentId":"P-1","orderId":"1","eventType":"PAID","paidAmount":"0.01","eventTime":"2025-06-01T08:00:00+08:00"}
            """;
    private final HandlePaymentNotificationUseCase notification = mock();
    private final PurchaseMetricsPort metrics = mock();
    private final MockMvc mvc = ApiTestSupport.http(new PaymentCallbackController(notification, metrics,
            ApiTestSupport.mapper(), Validation.buildDefaultValidatorFactory().getValidator(), SECRET)).build();

    private static MockHttpServletRequestBuilder callback(String body, String signedBody) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(SECRET.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        String signature = HexFormat.of().formatHex(mac.doFinal((TIMESTAMP + "." + signedBody).getBytes(StandardCharsets.UTF_8)));
        return post("/api/v1/internal/callbacks/payment").header("X-Payment-Timestamp", TIMESTAMP)
                .header("X-Payment-Signature", signature).contentType(MediaType.APPLICATION_JSON).content(body);
    }

    @Test
    void verifiesExactWireBytesBeforeParsingOrChangingOrder() throws Exception {
        mvc.perform(callback(BODY + " ", BODY)).andExpect(status().isForbidden());
        verify(metrics).recordCallbackRejected("invalid_signature");
        verifyNoInteractions(notification);
        mvc.perform(callback(BODY, BODY)).andExpect(status().isOk()).andExpect(jsonPath("$.ack").value("PROCESSED"));
        verify(notification).execute(any());
    }

    @Test
    void signedButMalformedIsRejectedAndMissingOrderOrTransientFailureIsNotAcknowledged() throws Exception {
        mvc.perform(callback("{}", "{}")).andExpect(status().isBadRequest());
        mvc.perform(callback("{", "{")).andExpect(status().isBadRequest());
        verifyNoInteractions(notification);
        doThrow(new DomainException(BusinessErrorCode.ORDER_NOT_FOUND))
                .doThrow(new IllegalStateException("database unavailable")).when(notification).execute(any());
        mvc.perform(callback(BODY, BODY)).andExpect(status().isNotFound()).andExpect(jsonPath("$.ack").doesNotExist());
        mvc.perform(callback(BODY, BODY)).andExpect(status().isServiceUnavailable()).andExpect(jsonPath("$.ack").doesNotExist());
    }
}
