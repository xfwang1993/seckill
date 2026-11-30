package com.xfwang1993.seckill.api.common;

import com.xfwang1993.seckill.api.order.PaymentCallbackController;
import com.xfwang1993.seckill.api.purchase.PurchaseController;
import com.xfwang1993.seckill.application.order.HandlePaymentNotificationUseCase;
import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.application.purchase.QueryPurchaseResultUseCase;
import com.xfwang1993.seckill.application.purchase.SubmitPurchaseUseCase;
import com.xfwang1993.seckill.domain.purchase.SignedTicketCodec;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;
import jakarta.validation.Validation;
import org.junit.jupiter.api.Test;
import org.springframework.core.MethodParameter;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.validation.beanvalidation.LocalValidatorFactoryBean;
import org.springframework.web.HttpMediaTypeNotSupportedException;
import org.springframework.web.HttpRequestMethodNotSupportedException;
import org.springframework.web.bind.MissingRequestHeaderException;
import org.springframework.web.servlet.resource.NoResourceFoundException;
import tools.jackson.databind.ObjectMapper;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HexFormat;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/**
 * Convergence verification suite for Wave 5 API layer (T114, T133, T134, T135).
 */
class Wave5ApiAndMetricsTest {

    @Test
    void t133_errorCodeRetryabilitySpecCopyAndLegacySignedTicketCompat() {
        assertTrue(BusinessErrorCode.ACTIVITY_NOT_STARTED.isRetryable());
        assertEquals("请先登录后再参与抢购", BusinessErrorCode.UNAUTHENTICATED.defaultMessage());
        assertEquals("活动已取消，去看看其他活动吧", BusinessErrorCode.ACTIVITY_CANCELED.defaultMessage());
        assertEquals("活动已结束，下次早点来哦", BusinessErrorCode.ACTIVITY_ENDED.defaultMessage());
        assertEquals("手慢了，商品已抢光", BusinessErrorCode.OUT_OF_STOCK.defaultMessage());
        assertEquals("操作太频繁了，请稍后再试", BusinessErrorCode.TOO_MANY_REQUESTS.defaultMessage());
        assertEquals("活动太火爆了，请稍后再试", BusinessErrorCode.SYSTEM_BUSY.defaultMessage());
        assertEquals("未找到抢购记录", BusinessErrorCode.TICKET_NOT_FOUND.defaultMessage());
        assertEquals("支付暂时不可用，请稍后重试", BusinessErrorCode.PAYMENT_UNAVAILABLE.defaultMessage());

        assertTrue(new String(IngressOverloadFilter.staticSystemBusyBytes(), StandardCharsets.UTF_8)
                .contains("活动太火爆了，请稍后再试"));
        assertTrue(new String(IngressOverloadFilter.staticTooManyRequestsBytes(), StandardCharsets.UTF_8)
                .contains("操作太频繁了，请稍后再试"));

        SignedTicketCodec codec = new SignedTicketCodec("tests-only-secret-material-32bytes");
        Instant start = Instant.parse("2027-01-01T12:00:00.123Z");
        String specMsg = "活动还没开始，" + start + " 准时开抢";
        String user = "买".repeat(64);
        String sku = "货".repeat(64);
        String compactTicket = codec.signFailedTicket(user, 99L, sku, BusinessErrorCode.ACTIVITY_NOT_STARTED, specMsg, Instant.EPOCH);
        assertTrue(compactTicket.length() <= 256);
        var decoded = codec.verifyAndDecodeFailedTicket(compactTicket, user).orElseThrow();
        assertEquals(specMsg, decoded.failMessage());
    }

    @Test
    void t134_t114_standardMvc4xxNonNullJsonLengthCapAndPurchaseMetricBoundary() throws Exception {
        PurchaseMetricsPort metrics = mock(PurchaseMetricsPort.class);
        GlobalExceptionHandler handler = new GlobalExceptionHandler(metrics);
        ObjectMapper mapper = new ObjectMapper();

        // @JsonInclude(NON_NULL) omits null details & currentState.
        var methodNotAllowed = handler.handleMethodNotSupported(new HttpRequestMethodNotSupportedException("DELETE"));
        assertEquals(HttpStatus.METHOD_NOT_ALLOWED, methodNotAllowed.getStatusCode());
        String json = mapper.writeValueAsString(methodNotAllowed.getBody());
        assertFalse(json.contains("\"details\""), json);
        assertFalse(json.contains("\"currentState\""), json);

        // 415 on purchase route records rejected INVALID_PARAMETER; non-purchase route does NOT.
        MockHttpServletRequest purchaseReq = new MockHttpServletRequest("POST", "/api/v1/campaigns/100/purchases");
        var mediaRes = handler.handleMediaTypeNotSupported(
                new HttpMediaTypeNotSupportedException("text/plain"), purchaseReq);
        assertEquals(HttpStatus.UNSUPPORTED_MEDIA_TYPE, mediaRes.getStatusCode());
        verify(metrics, times(1)).recordPurchaseRequest("rejected", "INVALID_PARAMETER");

        MockHttpServletRequest orderReq = new MockHttpServletRequest("POST", "/api/v1/orders/100/cancel");
        handler.handleMediaTypeNotSupported(new HttpMediaTypeNotSupportedException("text/plain"), orderReq);
        verify(metrics, times(1)).recordPurchaseRequest("rejected", "INVALID_PARAMETER");

        // MissingRequestHeaderException -> 400 with header name.
        MethodParameter dummyParam = new MethodParameter(
                Wave5ApiAndMetricsTest.class.getDeclaredMethod("dummyHeader", String.class), 0);
        var headerRes = handler.handleTypeOrBodyMismatch(
                new MissingRequestHeaderException("X-Req-Id", dummyParam), orderReq);
        assertEquals(HttpStatus.BAD_REQUEST, headerRes.getStatusCode());
        assertEquals("X-Req-Id", headerRes.getBody().details().getFirst().field());

        // NoResourceFoundException -> 404.
        var notFoundRes = handler.handleNoResourceFound(
                new NoResourceFoundException(org.springframework.http.HttpMethod.GET, "/api/v1/missing", "/api/v1/missing"));
        assertEquals(HttpStatus.NOT_FOUND, notFoundRes.getStatusCode());

        // PurchaseController caps oversized F1. path variable (>512) to TICKET_NOT_FOUND.
        PurchaseController controller = new PurchaseController(
                mock(SubmitPurchaseUseCase.class), mock(QueryPurchaseResultUseCase.class));
        MockHttpServletRequest authReq = new MockHttpServletRequest("GET", "/api/v1/purchase-tickets/x");
        authReq.setAttribute(AuthInterceptor.ATTR_USER_ID, "u1");
        String hugeF1 = "F1." + "a".repeat(600);
        DomainException ex = assertThrows(DomainException.class, () -> controller.result(hugeF1, authReq));
        assertEquals(BusinessErrorCode.TICKET_NOT_FOUND, ex.errorCode());
    }

    @Test
    void t114_t135_paymentCallbackTracksInFlightBacklogGaugeAndLogsRejection() throws Exception {
        HandlePaymentNotificationUseCase uc = mock(HandlePaymentNotificationUseCase.class);
        PurchaseMetricsPort metrics = mock(PurchaseMetricsPort.class);
        AtomicLong peakGauge = new AtomicLong(0);
        AtomicLong latestGauge = new AtomicLong(-1);
        doAnswer(inv -> {
            long val = inv.getArgument(1);
            latestGauge.set(val);
            peakGauge.accumulateAndGet(val, Math::max);
            return null;
        }).when(metrics).updateBacklogGauge(eq("payment_notify"), anyLong());

        String secret = "test-payment-callback-secret-32bytes";
        var validatorFactory = new LocalValidatorFactoryBean();
        validatorFactory.afterPropertiesSet();
        PaymentCallbackController controller = new PaymentCallbackController(
                uc, metrics, new ObjectMapper(), validatorFactory, secret);

        // Invalid signature rejects with FORBIDDEN, updates & resets payment_notify gauge to 0.
        byte[] payload = "{\"paymentId\":\"P1\",\"orderId\":\"1001\",\"eventType\":\"PAID\",\"paidAmount\":\"99.00\",\"eventTime\":\"2026-11-30T10:00:00Z\"}"
                .getBytes(StandardCharsets.UTF_8);
        assertThrows(DomainException.class, () -> controller.receive("bad", "1700000000", payload));
        assertEquals(1L, peakGauge.get());
        assertEquals(0L, latestGauge.get());
        verify(metrics).recordCallbackRejected("invalid_signature");

        // Valid signature succeeds and decrements gauge back to 0.
        String ts = "1700000001";
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        mac.update((ts + ".").getBytes(StandardCharsets.UTF_8));
        String sig = HexFormat.of().formatHex(mac.doFinal(payload));

        assertEquals("PROCESSED", controller.receive(sig, ts, payload).ack());
        assertEquals(0L, latestGauge.get());
    }

    @SuppressWarnings("unused")
    private static void dummyHeader(String h) {
    }
}
