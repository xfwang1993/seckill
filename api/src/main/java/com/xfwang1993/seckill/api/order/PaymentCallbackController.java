package com.xfwang1993.seckill.api.order;

import com.xfwang1993.seckill.api.common.ApiId;
import com.xfwang1993.seckill.application.order.HandlePaymentNotificationUseCase;
import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;
import com.xfwang1993.seckill.domain.shared.FieldViolation;
import jakarta.validation.Validator;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.concurrent.atomic.AtomicInteger;

@RestController
public final class PaymentCallbackController {
    private static final Logger log = LoggerFactory.getLogger(PaymentCallbackController.class);
    private final HandlePaymentNotificationUseCase notification;
    private final PurchaseMetricsPort metrics;
    private final ObjectMapper mapper;
    private final Validator validator;
    private final SecretKeySpec callbackKey;
    private final AtomicInteger inFlightCallbacks = new AtomicInteger(0);

    public PaymentCallbackController(HandlePaymentNotificationUseCase notification, PurchaseMetricsPort metrics,
            ObjectMapper mapper, Validator validator, @Value("${seckill.payment-callback.hmac-secret}") String secret) {
        this.notification = notification;
        this.metrics = metrics;
        this.mapper = mapper;
        this.validator = validator;
        if (secret == null || secret.isBlank()) {
            throw new IllegalArgumentException("Payment callback HMAC secret is required");
        }
        this.callbackKey = new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256");
    }

    public record PaymentNotificationRequest(@NotBlank @Size(max = 64) String paymentId, @NotBlank String orderId,
            @NotNull HandlePaymentNotificationUseCase.EventType eventType, String paidAmount, @NotNull Instant eventTime) { }
    public record CallbackAck(String ack) { }

    @PostMapping(path = "/api/v1/internal/callbacks/payment", consumes = MediaType.APPLICATION_JSON_VALUE)
    public CallbackAck receive(@RequestHeader(name = "X-Payment-Signature", required = false) String signature,
            @RequestHeader(name = "X-Payment-Timestamp", required = false) String timestamp,
            @RequestBody(required = false) byte[] rawBody) {
        metrics.updateBacklogGauge("payment_notify", inFlightCallbacks.incrementAndGet());
        try {
            if (rawBody == null || !validSignature(signature, timestamp, rawBody)) {
                metrics.recordCallbackRejected("invalid_signature");
                log.warn("event=payment_callback_rejected reason=invalid_signature timestamp={} bodyBytes={}",
                        timestamp, rawBody == null ? 0 : rawBody.length);
                throw new DomainException(BusinessErrorCode.FORBIDDEN, "支付通知验签失败");
            }

            PaymentNotificationRequest body;
            try {
                body = mapper.readValue(rawBody, PaymentNotificationRequest.class);
            } catch (JacksonException ex) {
                log.warn("event=payment_callback_rejected reason=malformed_json bodyBytes={}", rawBody.length);
                throw DomainException.invalidParameter("body", "支付通知报文格式不合法");
            }
            if (body == null) {
                log.warn("event=payment_callback_rejected reason=empty_body");
                throw DomainException.invalidParameter("body", "支付通知不能为空");
            }
            var errors = validator.validate(body);
            if (!errors.isEmpty()) {
                log.warn("event=payment_callback_rejected reason=invalid_fields orderId={} paymentId={} violations={}",
                        body.orderId(), body.paymentId(), errors.size());
                throw DomainException.invalidParameters(errors.stream().map(v ->
                        new FieldViolation(v.getPropertyPath().toString(), v.getMessage())).toList());
            }
            BigDecimal paidAmount;
            try {
                paidAmount = body.paidAmount() == null ? null : new BigDecimal(body.paidAmount());
            } catch (NumberFormatException ex) {
                log.warn("event=payment_callback_rejected reason=invalid_paid_amount orderId={} paymentId={}",
                        body.orderId(), body.paymentId());
                throw DomainException.invalidParameter("paidAmount", "实付金额格式不合法");
            }
            var command = new HandlePaymentNotificationUseCase.Command(body.paymentId(), ApiId.parse(body.orderId(), "orderId"),
                    body.eventType(), paidAmount, body.eventTime());
            try {
                notification.execute(command);
            } catch (DomainException ex) {
                if (ex.errorCode() == BusinessErrorCode.ORDER_NOT_FOUND) {
                    log.warn("event=payment_callback_rejected reason=order_not_found orderId={} paymentId={}",
                            command.orderId(), command.paymentId());
                }
                throw ex;
            } catch (RuntimeException ex) {
                log.warn("event=payment_callback_deferred orderId={} paymentId={}",
                        command.orderId(), command.paymentId(), ex);
                throw new DomainException(BusinessErrorCode.DEPENDENCY_UNAVAILABLE, "支付通知暂未处理，请稍后重试", ex);
            }
            return new CallbackAck("PROCESSED");
        } finally {
            metrics.updateBacklogGauge("payment_notify", Math.max(0, inFlightCallbacks.decrementAndGet()));
        }
    }

    private boolean validSignature(String signature, String timestamp, byte[] body) {
        if (timestamp == null || timestamp.isBlank() || signature == null || signature.length() != 64) {
            return false;
        }
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(callbackKey);
            mac.update(timestamp.getBytes(StandardCharsets.UTF_8));
            mac.update((byte) '.');
            return MessageDigest.isEqual(mac.doFinal(body), HexFormat.of().parseHex(signature));
        } catch (IllegalArgumentException malformed) {
            return false;
        } catch (GeneralSecurityException ex) {
            throw new IllegalStateException("HmacSHA256 unavailable", ex);
        }
    }
}
