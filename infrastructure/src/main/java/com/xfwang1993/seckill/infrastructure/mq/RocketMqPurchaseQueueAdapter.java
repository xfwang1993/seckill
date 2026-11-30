package com.xfwang1993.seckill.infrastructure.mq;

import com.xfwang1993.seckill.application.port.OrderAsyncEventPort;
import com.xfwang1993.seckill.application.port.PurchaseQueuePort;
import com.xfwang1993.seckill.domain.audit.AuditEvent;
import com.xfwang1993.seckill.domain.audit.AuditEventRepository;
import com.xfwang1993.seckill.infrastructure.observability.MdcPropagator;
import org.apache.rocketmq.client.apis.ClientException;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.message.Message;
import org.apache.rocketmq.client.apis.message.MessageBuilder;
import org.apache.rocketmq.client.apis.producer.Producer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/**
 * RocketMQ 5.x producer implementing synchronous broker-confirmed {@code seckill-order-create}
 * and delayed self-produce/self-consume topics using {@code setDeliveryTimestamp} (T036, contracts/async-events-and-reconciliation.md).
 */
public final class RocketMqPurchaseQueueAdapter implements PurchaseQueuePort, OrderAsyncEventPort {

    private static final Logger log = LoggerFactory.getLogger(RocketMqPurchaseQueueAdapter.class);
    public static final String PROP_SPAN_ID = "spanId";
    public static final String PROP_TRACE_ID = "traceId";
    public static final String PROP_SCHEMA_VERSION = "schemaVersion";
    public static final String PROP_ATTEMPT = "attempt";

    private final ClientServiceProvider provider;
    private final Producer producer;
    private final AuditEventRepository auditRepository;
    private final Clock clock;
    private final String orderCreateTopic;
    private final String paymentCreateTopic;
    private final String channelDeductTopic;
    private final String redisSyncTopic;
    private final String auditEventTopic;

    public RocketMqPurchaseQueueAdapter(
            ClientServiceProvider provider,
            Producer producer,
            Clock clock,
            String orderCreateTopic,
            String paymentCreateTopic,
            String channelDeductTopic,
            String redisSyncTopic,
            String auditEventTopic,
            AuditEventRepository auditRepository) {
        this.auditRepository = Objects.requireNonNull(auditRepository);
        this.provider = Objects.requireNonNull(provider);
        this.producer = Objects.requireNonNull(producer);
        this.clock = Objects.requireNonNull(clock);
        this.orderCreateTopic = Objects.requireNonNull(orderCreateTopic);
        this.paymentCreateTopic = Objects.requireNonNull(paymentCreateTopic);
        this.channelDeductTopic = Objects.requireNonNull(channelDeductTopic);
        this.redisSyncTopic = Objects.requireNonNull(redisSyncTopic);
        this.auditEventTopic = Objects.requireNonNull(auditEventTopic);
    }

    @Override
    public void publishOrderCreateSync(OrderCreateMessage msg) {
        String trace = msg.traceId() == null || msg.traceId().isBlank() ? MdcPropagator.currentOrNewTraceId() : msg.traceId();
        sendSync(orderCreateTopic, Long.toString(msg.ticketId()), MqEvents.OrderCreate.from(msg, trace), null, 0, trace);
    }

    @Override
    public void publishPaymentCreate(long orderId, Duration delay) {
        publishPaymentCreateWithAttempt(orderId, delay, initialAttempt(delay));
    }

    public void publishPaymentCreateWithAttempt(long orderId, Duration delay, int attempt) {
        sendSync(paymentCreateTopic, Long.toString(orderId),
                new MqEvents.PaymentCreate(MqEvents.VERSION, Long.toString(orderId)), delay, attempt, MdcPropagator.currentOrNewTraceId());
    }

    @Override
    public void publishChannelDeduct(long orderId, long campaignId, String skuId, Instant paidAt, Duration delay) {
        publishChannelDeductWithAttempt(orderId, campaignId, skuId, paidAt, delay, initialAttempt(delay));
    }

    public void publishChannelDeductWithAttempt(long orderId, long campaignId, String skuId, Instant paidAt, Duration delay, int attempt) {
        var event = new MqEvents.ChannelDeduct(MqEvents.VERSION, Long.toString(orderId), Long.toString(campaignId),
                skuId, 1, paidAt.toEpochMilli());
        sendSync(channelDeductTopic, Long.toString(orderId), event, delay, attempt, MdcPropagator.currentOrNewTraceId());
    }

    @Override
    public void publishRedisSync(long orderId, long campaignId, String skuId, Duration delay) {
        publishRedisSyncWithAttempt(orderId, campaignId, skuId, delay, initialAttempt(delay));
    }

    public void publishRedisSyncWithAttempt(long orderId, long campaignId, String skuId, Duration delay, int attempt) {
        var event = new MqEvents.RedisSync(MqEvents.VERSION, Long.toString(orderId), Long.toString(campaignId), skuId);
        sendSync(redisSyncTopic, Long.toString(orderId), event, delay, attempt, MdcPropagator.currentOrNewTraceId());
    }

    @Override
    public void publishAuditEvent(AuditEvent e) {
        Message message = buildMessage(auditEventTopic, Long.toString(e.orderId()), MqEvents.Audit.from(e),
                null, 0, MdcPropagator.currentOrNewTraceId());
        Runnable persist = MdcPropagator.wrap(() -> {
            try {
                auditRepository.saveIgnore(e);
            } catch (RuntimeException saveFailure) {
                log.error("event=audit_fallback_failed eventId={}", e.eventId(), saveFailure);
            }
        });
        producer.sendAsync(message).whenComplete((receipt, failure) -> {
            if (failure != null) {
                persist.run();
            }
        });
    }

    private Message buildMessage(String topic, String key, MqEvents.Event event, Duration delay, int attempt, String traceId) {
        String span = MDC.get(MdcPropagator.SPAN_ID);
        MessageBuilder builder = provider.newMessageBuilder()
                .setTopic(topic)
                .setKeys(key)
                .setBody(MqEvents.encode(event))
                .addProperty(PROP_SCHEMA_VERSION, Integer.toString(MqEvents.VERSION))
                .addProperty(PROP_SPAN_ID, span == null || span.isBlank() ? MdcPropagator.newId().substring(0, 16) : span)
                .addProperty(PROP_TRACE_ID, traceId == null || traceId.isBlank() ? MdcPropagator.newId() : traceId)
                .addProperty(PROP_ATTEMPT, Integer.toString(attempt));
        // DELAY topics must always receive a delay-type message, including an immediate compensation trigger.
        if (delay != null) {
            builder.setDeliveryTimestamp(clock.millis() + Math.max(0, delay.toMillis()));
        }
        return builder.build();
    }

    private static int initialAttempt(Duration delay) {
        Objects.requireNonNull(delay);
        return delay.isPositive() ? 1 : 0;
    }

    private void sendSync(String topic, String key, MqEvents.Event event, Duration delay, int attempt, String traceId) {
        Message message = buildMessage(topic, key, event, delay, attempt, traceId);
        try {
            producer.send(message);
        } catch (ClientException ex) {
            boolean ambiguous = isAmbiguousDelivery(ex);
            throw new PurchaseQueuePort.PublishException(ambiguous,
                    "RocketMQ send failed for topic=" + topic + ", key=" + key + ", ambiguous=" + ambiguous, ex);
        }
    }

    private static boolean isAmbiguousDelivery(ClientException ex) {
        String simpleName = ex.getClass().getSimpleName();
        if ("BadRequestException".equals(simpleName)
                || "ForbiddenException".equals(simpleName)
                || "UnauthorizedException".equals(simpleName)
                || "NotFoundException".equals(simpleName)
                || "PayloadTooLargeException".equals(simpleName)
                || "UnsupportedException".equals(simpleName)) {
            return false;
        }
        String msg = ex.getMessage();
        if (msg != null && (msg.contains("Connection refused") || msg.contains("is not running") || msg.contains("has been closed"))) {
            return false;
        }
        // Timeouts, transport resets, 5xx, and unknown transport errors may have persisted the message on the broker.
        return true;
    }

}
