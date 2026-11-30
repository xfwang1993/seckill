package com.xfwang1993.seckill.infrastructure.mq;

import com.xfwang1993.seckill.application.order.GetOrCreatePaymentUseCase;
import com.xfwang1993.seckill.application.port.PurchaseQueuePort.OrderCreateMessage;
import com.xfwang1993.seckill.application.purchase.ProcessOrderCreationUseCase;
import com.xfwang1993.seckill.domain.audit.AuditEvent;
import com.xfwang1993.seckill.domain.audit.AuditEventRepository;
import com.xfwang1993.seckill.domain.audit.AuditEventType;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.consumer.ConsumeResult;
import org.apache.rocketmq.client.apis.consumer.SimpleConsumer;
import org.apache.rocketmq.client.apis.message.Message;
import org.apache.rocketmq.client.apis.message.MessageView;
import org.apache.rocketmq.client.apis.producer.Producer;
import org.apache.rocketmq.client.apis.producer.SendReceipt;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.slf4j.MDC;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class RocketMqWireIT {
    private final Clock clock = Clock.fixed(Instant.parse("2026-11-29T12:00:00Z"), ZoneOffset.UTC);
    private final Producer broker = mock();
    private final AuditEventRepository audits = mock();
    private final RocketMqPurchaseQueueAdapter producer = new RocketMqPurchaseQueueAdapter(
            ClientServiceProvider.loadService(), broker, clock, "order", "payment", "channel", "redis", "audit", audits);
    private final JsonMapper json = JsonMapper.builder().build();

    @Test
    void sdkMessagesMatchContractAndConsumersReadThemWithoutLossOfPrecision() throws Exception {
        long ticket = 9_007_199_254_740_993L;
        var order = new OrderCreateMessage(ticket, "user-一", 12, "SKU-|", clock.instant(), "trace-01");
        try (var span = MDC.putCloseable("spanId", "span-01")) {
            producer.publishOrderCreateSync(order);
            producer.publishChannelDeductWithAttempt(13L, 12L, "SKU-|", clock.instant(), Duration.ofSeconds(5), 2);
            producer.publishPaymentCreate(13, Duration.ZERO);
            producer.publishRedisSync(13, 12, "SKU-|", Duration.ZERO);
        }

        ArgumentCaptor<Message> messages = ArgumentCaptor.forClass(Message.class);
        verify(broker, times(4)).send(messages.capture());
        List<Message> all = messages.getAllValues();
        Message orderMessage = all.get(0);
        assertThat(orderMessage.getProperties()).containsEntry("schemaVersion", "1").containsEntry("spanId", "span-01")
                .containsEntry("traceId", "trace-01");
        assertThat(orderMessage.getKeys()).containsExactly(Long.toString(ticket));
        JsonNode orderWire = json.readTree(body(orderMessage));
        assertThat(orderWire.get("ticketId").isString()).isTrue();
        assertThat(orderWire.get("campaignId").isString()).isTrue();
        assertThat(orderWire.get("acceptedAtEpochMs").longValue()).isEqualTo(clock.millis());
        assertThat(MqEvents.readOrder(view(orderMessage)).command()).isEqualTo(order);
        Message channel = all.get(1);
        assertThat(channel.getDeliveryTimestamp()).contains(clock.millis() + 5000);
        assertThat(channel.getProperties()).containsEntry("attempt", "2");
        JsonNode channelWire = json.readTree(body(channel));
        assertThat(channelWire.get("quantity").intValue()).isEqualTo(1);
        assertThat(channelWire.get("orderId").asString()).isEqualTo("13");
        assertThat(MqEvents.readChannel(view(channel)).paidAtEpochMs()).isEqualTo(clock.millis());
        assertThat(MqEvents.readPayment(view(all.get(2))).orderId()).isEqualTo("13");
        assertThat(MqEvents.readRedis(view(all.get(3))).skuId()).isEqualTo("SKU-|");
    }

    @Test
    void preMigrationMessagesOnAllFiveTopicsRemainReadable() {
        var props = Map.of("traceId", "legacy", "schemaVersion", "1");
        String sku = b64("宝|1");
        assertThat(MqEvents.readOrder(view("21|" + b64("u") + "|9|" + sku + "|123|" + b64("legacy"), props)).command())
                .isEqualTo(new OrderCreateMessage(21, "u", 9, "宝|1", Instant.ofEpochMilli(123), "legacy"));
        assertThat(MqEvents.readPayment(view("42", props)).orderId()).isEqualTo("42");
        assertThat(MqEvents.readRedis(view("42|9|" + sku, props)).skuId()).isEqualTo("宝|1");
        assertThat(MqEvents.readChannel(view("42|9|" + sku + "|123", props)).quantity()).isEqualTo(1);
        var audit = MqEvents.readAudit(view("100|9|" + sku + "|0|" + b64("u") + "|POST_QUEUE_FAILED|0|"
                + b64("21") + "|" + b64("ACTIVITY_ENDED") + "|" + b64("MQ") + "|123", props)).event();
        assertThat(audit.orderId()).isZero();
        assertThat(audit.eventType()).isEqualTo(AuditEventType.POST_QUEUE_FAILED);
    }

    @Test
    void unsupportedVersionAndMalformedMessagesAreNotAcknowledged() {
        ProcessOrderCreationUseCase process = mock();
        var listener = new OrderCreateConsumer(process);
        assertThat(listener.consume(view("malformed", Map.of("schemaVersion", "1")))).isEqualTo(ConsumeResult.FAILURE);
        assertThat(listener.consume(view("{\"schemaVersion\":2}", Map.of("schemaVersion", "2")))).isEqualTo(ConsumeResult.FAILURE);
        assertThat(listener.consume(view("{\"schemaVersion\":1}", Map.of("schemaVersion", "1")))).isEqualTo(ConsumeResult.FAILURE);
        verifyNoInteractions(process);
    }

    @Test
    void consumesInMessageTraceScopeAndRestoresThreadContext() {
        ProcessOrderCreationUseCase process = mock();
        doAnswer(ignored -> {
            assertThat(MDC.get("traceId")).isEqualTo("from-message");
            assertThat(MDC.get("spanId")).isEqualTo("from-span");
            return Optional.empty();
        }).when(process).execute(any());
        try (var trace = MDC.putCloseable("traceId", "previous-trace"); var span = MDC.putCloseable("spanId", "old-span")) {
            var delivery = view("21|" + b64("u") + "|9|" + b64("sku") + "|123|" + b64("from-message"),
                    Map.of("traceId", "from-message", "spanId", "from-span"));
            assertThat(new OrderCreateConsumer(process).consume(delivery)).isEqualTo(ConsumeResult.SUCCESS);
            assertThat(MDC.get("traceId")).isEqualTo("previous-trace");
            assertThat(MDC.get("spanId")).isEqualTo("old-span");
        }
    }

    @Test
    void acknowledgesDelayedRetryOnlyAfterPublishingIt() {
        GetOrCreatePaymentUseCase create = mock();
        var retryProducer = mock(RocketMqPurchaseQueueAdapter.class);
        var consumer = new PaymentCreateConsumer(create, retryProducer);
        var msg = view("42", Map.of("attempt", "1"));
        assertThat(consumer.consume(msg)).isEqualTo(ConsumeResult.SUCCESS);
        verify(retryProducer).publishPaymentCreateWithAttempt(42, Duration.ofSeconds(15), 2);
        doThrow(new IllegalStateException("broker unavailable")).when(retryProducer)
                .publishPaymentCreateWithAttempt(42, Duration.ofSeconds(15), 2);
        assertThat(consumer.consume(msg)).isEqualTo(ConsumeResult.FAILURE);
        assertThat(consumer.consume(view("42", Map.of("attempt", "4")))).isEqualTo(ConsumeResult.FAILURE);
    }

    @Test
    void asyncAuditFallbackAndConsumerOnlyAckAfterSuccessfulPersistence() {
        var audit = new AuditEvent(123, 9, "sku", 0, "u", AuditEventType.POST_QUEUE_FAILED, 0, "21",
                null, "MQ", clock.instant());
        var ack = new CompletableFuture<SendReceipt>();
        when(broker.sendAsync(any())).thenReturn(ack);
        producer.publishAuditEvent(audit);
        verifyNoInteractions(audits);
        ack.completeExceptionally(new RuntimeException("broker unavailable"));
        verify(audits).saveIgnore(audit);

        ArgumentCaptor<Message> sent = ArgumentCaptor.forClass(Message.class);
        verify(broker).sendAsync(sent.capture());
        assertThat(MqEvents.readAudit(view(sent.getValue())).event()).isEqualTo(audit);
        var consumer = new AuditEventBatchConsumer(audits);
        assertThat(consumer.consume(view(sent.getValue()))).isEqualTo(ConsumeResult.SUCCESS);
        verify(audits).saveBatchIgnore(List.of(audit));
        doThrow(new IllegalStateException("database unavailable")).when(audits).saveBatchIgnore(List.of(audit));
        assertThat(consumer.consume(view(sent.getValue()))).isEqualTo(ConsumeResult.FAILURE);
    }

    @Test
    @SuppressWarnings("unchecked")
    void t119_simpleConsumerBatchesUpTo500AndAcksStrictlyAfterDbCommit() throws Exception {
        AuditEventRepository batchAudits = mock();
        SimpleConsumer simpleConsumer = mock();
        var consumer = new AuditEventBatchConsumer(batchAudits);

        List<MessageView> total500 = new ArrayList<>(500);
        for (int i = 1; i <= 500; i++) {
            String legacyBody = (1000 + i) + "|9|" + b64("sku-1") + "|" + i + "|" + b64("u-" + i)
                    + "|STOCK_DEDUCT|-1|" + b64("t-" + i) + "|" + b64("ORDER_CREATED")
                    + "|" + b64("MQ") + "|123";
            total500.add(view(legacyBody, Map.of("schemaVersion", "1")));
        }

        AtomicInteger cursor = new AtomicInteger(0);
        when(simpleConsumer.receive(org.mockito.ArgumentMatchers.anyInt(), any(Duration.class))).thenAnswer(inv -> {
            int max = inv.getArgument(0);
            int start = cursor.getAndAdd(max);
            if (start >= total500.size()) {
                return List.of();
            }
            return total500.subList(start, Math.min(total500.size(), start + max));
        });

        int acked = consumer.pollAndPersistBatch(simpleConsumer, 500, Duration.ofSeconds(5));
        assertThat(acked).isEqualTo(500);

        ArgumentCaptor<List<AuditEvent>> persistedBatch = ArgumentCaptor.forClass(List.class);
        verify(batchAudits, times(1)).saveBatchIgnore(persistedBatch.capture());
        assertThat(persistedBatch.getValue()).hasSize(500);
        verify(simpleConsumer, times(500)).ack(any(MessageView.class));

        // Failure case: DB failure must leave all pulled messages unacknowledged for redelivery.
        AuditEventRepository failingAudits = mock();
        SimpleConsumer failSimpleConsumer = mock();
        when(failSimpleConsumer.receive(org.mockito.ArgumentMatchers.anyInt(), any(Duration.class)))
                .thenReturn(total500.subList(0, 10))
                .thenReturn(List.of());
        doThrow(new IllegalStateException("db down")).when(failingAudits).saveBatchIgnore(any());

        var failConsumer = new AuditEventBatchConsumer(failingAudits);
        org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,
                () -> failConsumer.pollAndPersistBatch(failSimpleConsumer, 500, Duration.ofSeconds(5)));
        verify(failSimpleConsumer, times(0)).ack(any(MessageView.class));
    }

    private static String b64(String text) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(text.getBytes(StandardCharsets.UTF_8));
    }

    private static String body(Message message) {
        return StandardCharsets.UTF_8.decode(message.getBody().duplicate()).toString();
    }

    private static MessageView view(Message message) {
        return view(body(message), message.getProperties());
    }

    private static MessageView view(String body, Map<String, String> properties) {
        MessageView message = mock();
        when(message.getBody()).thenReturn(ByteBuffer.wrap(body.getBytes(StandardCharsets.UTF_8)));
        when(message.getProperties()).thenReturn(properties);
        return message;
    }
}
