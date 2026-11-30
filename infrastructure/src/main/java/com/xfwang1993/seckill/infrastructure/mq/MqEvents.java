package com.xfwang1993.seckill.infrastructure.mq;

import com.xfwang1993.seckill.application.port.PurchaseQueuePort.OrderCreateMessage;
import com.xfwang1993.seckill.domain.audit.AuditEvent;
import com.xfwang1993.seckill.domain.audit.AuditEventType;
import org.apache.rocketmq.client.apis.message.MessageView;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.function.Function;

/** Versioned UTF-8 JSON payloads. The delimited decoder allows outstanding pre-migration messages to drain. */
final class MqEvents {
    static final int VERSION = 1;
    private static final JsonMapper JSON = JsonMapper.builder()
            .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES, DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .build();

    private MqEvents() { }

    interface Event {
        int schemaVersion();
    }

    record OrderCreate(int schemaVersion, String ticketId, String userId, String campaignId, String skuId,
                       long acceptedAtEpochMs, String traceId) implements Event {
        static OrderCreate from(OrderCreateMessage message, String traceId) {
            return new OrderCreate(VERSION, Long.toString(message.ticketId()), message.userId(), Long.toString(message.campaignId()),
                    message.skuId(), message.acceptedAt().toEpochMilli(), traceId);
        }

        OrderCreateMessage command() {
            return new OrderCreateMessage(id(ticketId), required(userId), id(campaignId), required(skuId),
                    Instant.ofEpochMilli(acceptedAtEpochMs), traceId);
        }
    }

    record PaymentCreate(int schemaVersion, String orderId) implements Event { }
    record RedisSync(int schemaVersion, String orderId, String campaignId, String skuId) implements Event { }
    record ChannelDeduct(int schemaVersion, String orderId, String campaignId, String skuId,
                         int quantity, long paidAtEpochMs) implements Event { }
    record Audit(int schemaVersion, String eventId, String campaignId, String skuId, String orderId, String userId,
                 AuditEventType eventType, int stockDelta, String bizRefId, String detail, String source,
                 long occurredAtEpochMs) implements Event {
        static Audit from(AuditEvent e) {
            return new Audit(VERSION, Long.toString(e.eventId()), Long.toString(e.campaignId()), e.skuId(),
                    Long.toString(e.orderId()), e.userId(), e.eventType(), e.stockDelta(), e.bizRefId(),
                    e.detail(), e.source(), e.occurredAt().toEpochMilli());
        }

        AuditEvent event() {
            // Post-queue failures have no order. Their audit orderId is zero.
            return new AuditEvent(id(eventId), id(campaignId), skuId, Long.parseLong(orderId), userId,
                    eventType, stockDelta, bizRefId, detail, source, Instant.ofEpochMilli(occurredAtEpochMs));
        }
    }

    static byte[] encode(Event event) {
        return JSON.writeValueAsBytes(event);
    }

    static OrderCreate readOrder(MessageView message) {
        return read(message, OrderCreate.class, 6, p -> new OrderCreate(VERSION, p[0], decode(p[1]), p[2],
                decode(p[3]), Long.parseLong(p[4]), decode(p[5])));
    }

    static PaymentCreate readPayment(MessageView message) {
        return read(message, PaymentCreate.class, 1, p -> new PaymentCreate(VERSION, p[0]));
    }

    static ChannelDeduct readChannel(MessageView message) {
        return read(message, ChannelDeduct.class, 4, p -> new ChannelDeduct(VERSION, p[0], p[1], decode(p[2]), 1,
                Long.parseLong(p[3])));
    }

    static RedisSync readRedis(MessageView message) {
        return read(message, RedisSync.class, 3, p -> new RedisSync(VERSION, p[0], p[1], decode(p[2])));
    }

    static Audit readAudit(MessageView message) {
        return read(message, Audit.class, 11, p -> new Audit(VERSION, p[0], p[1], decode(p[2]), p[3], decode(p[4]),
                AuditEventType.valueOf(p[5]), Integer.parseInt(p[6]), decode(p[7]), decode(p[8]), decode(p[9]),
                Long.parseLong(p[10])));
    }

    static long id(String value) {
        long parsed = Long.parseLong(value);
        if (parsed <= 0) {
            throw new IllegalArgumentException("A positive event ID is required");
        }
        return parsed;
    }

    static String required(String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing event identifier");
        }
        return value;
    }

    private static <T extends Event> T read(MessageView message, Class<T> type, int legacyFields, Function<String[], T> legacy) {
        String version = message.getProperties().get(RocketMqPurchaseQueueAdapter.PROP_SCHEMA_VERSION);
        String body = StandardCharsets.UTF_8.decode(message.getBody().asReadOnlyBuffer()).toString().strip();
        if (body.startsWith("{")) {
            if (!Integer.toString(VERSION).equals(version)) {
                throw new IllegalArgumentException("Unsupported RocketMQ schemaVersion property");
            }
            T event = JSON.readValue(body, type);
            if (event.schemaVersion() != VERSION) {
                throw new IllegalArgumentException("Unsupported RocketMQ payload schemaVersion");
            }
            return event;
        }
        if (version != null && !Integer.toString(VERSION).equals(version)) {
            throw new IllegalArgumentException("Unsupported legacy RocketMQ schemaVersion");
        }
        String[] parts = body.split("\\|", -1);
        if (parts.length != legacyFields) {
            throw new IllegalArgumentException("Malformed legacy RocketMQ event");
        }
        return legacy.apply(parts);
    }

    private static String decode(String encoded) {
        return new String(Base64.getUrlDecoder().decode(encoded), StandardCharsets.UTF_8);
    }
}
