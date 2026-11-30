package com.xfwang1993.seckill.infrastructure.mq;

import com.xfwang1993.seckill.application.order.CancelOrderUseCase;
import com.xfwang1993.seckill.application.order.DeductChannelInventoryUseCase;
import org.apache.rocketmq.client.apis.consumer.ConsumeResult;
import org.apache.rocketmq.client.apis.message.MessageView;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

/**
 * Consumer behavior verification for {@link ChannelDeductConsumer} and {@link RedisSyncConsumer} (T132, T055, T061).
 */
class AsyncConsumersIT {

    @Test
    void channelDeductConsumerHandlesSuccessDelayedBackoffRetryPublishFailureAndBadQuantity() {
        DeductChannelInventoryUseCase useCase = mock(DeductChannelInventoryUseCase.class);
        RocketMqPurchaseQueueAdapter producer = mock(RocketMqPurchaseQueueAdapter.class);
        ChannelDeductConsumer consumer = new ChannelDeductConsumer(useCase, producer);

        String validJson = "{\"schemaVersion\":1,\"orderId\":\"101\",\"campaignId\":\"7\",\"skuId\":\"sku-1\",\"quantity\":1,\"paidAtEpochMs\":5000}";

        // 1) Success -> ACK, zero retries published.
        when(useCase.executeForOrder(101L)).thenReturn(true);
        assertThat(consumer.consume(view(validJson, Map.of("schemaVersion", "1", "attempt", "0"))))
                .isEqualTo(ConsumeResult.SUCCESS);
        verifyNoInteractions(producer);

        // 2) Failure on attempt 0 -> schedules 2s delay attempt 1, then ACKs current message.
        when(useCase.executeForOrder(101L)).thenReturn(false);
        assertThat(consumer.consume(view(validJson, Map.of("schemaVersion", "1", "attempt", "0"))))
                .isEqualTo(ConsumeResult.SUCCESS);
        verify(producer).publishChannelDeductWithAttempt(101L, 7L, "sku-1", Instant.ofEpochMilli(5000L), Duration.ofSeconds(2), 1);

        // 3) Failure on attempt 2 -> schedules 15s delay attempt 3.
        assertThat(consumer.consume(view(validJson, Map.of("schemaVersion", "1", "attempt", "2"))))
                .isEqualTo(ConsumeResult.SUCCESS);
        verify(producer).publishChannelDeductWithAttempt(101L, 7L, "sku-1", Instant.ofEpochMilli(5000L), Duration.ofSeconds(15), 3);

        // 4) Retry publish throws -> returns FAILURE so broker redelivers.
        doThrow(new IllegalStateException("broker down")).when(producer)
                .publishChannelDeductWithAttempt(eq(101L), eq(7L), eq("sku-1"), any(), eq(Duration.ofSeconds(30)), eq(4));
        assertThat(consumer.consume(view(validJson, Map.of("schemaVersion", "1", "attempt", "3"))))
                .isEqualTo(ConsumeResult.FAILURE);

        // 5) Exhausted attempt (5 >= DELAY_SECONDS.length) -> returns FAILURE.
        assertThat(consumer.consume(view(validJson, Map.of("schemaVersion", "1", "attempt", "5"))))
                .isEqualTo(ConsumeResult.FAILURE);

        // 6) Invalid quantity != 1 -> returns FAILURE without calling use case.
        String badQtyJson = "{\"schemaVersion\":1,\"orderId\":\"102\",\"campaignId\":\"7\",\"skuId\":\"sku-1\",\"quantity\":2,\"paidAtEpochMs\":5000}";
        assertThat(consumer.consume(view(badQtyJson, Map.of("schemaVersion", "1"))))
                .isEqualTo(ConsumeResult.FAILURE);
        verify(useCase, never()).executeForOrder(102L);
    }

    @Test
    void redisSyncConsumerHandlesSuccessDelayedBackoffRetryPublishFailureAndMalformedPayload() {
        CancelOrderUseCase cancelUseCase = mock(CancelOrderUseCase.class);
        RocketMqPurchaseQueueAdapter producer = mock(RocketMqPurchaseQueueAdapter.class);
        RedisSyncConsumer consumer = new RedisSyncConsumer(cancelUseCase, producer);

        String validJson = "{\"schemaVersion\":1,\"orderId\":\"201\",\"campaignId\":\"9\",\"skuId\":\"sku-9\"}";

        // 1) Success -> ACK, no retry.
        when(cancelUseCase.syncCanceledOrderToRedis(201L)).thenReturn(true);
        assertThat(consumer.consume(view(validJson, Map.of("schemaVersion", "1", "attempt", "0"))))
                .isEqualTo(ConsumeResult.SUCCESS);
        verifyNoInteractions(producer);

        // 2) Failure on attempt 0 -> schedules 5s delay attempt 1.
        when(cancelUseCase.syncCanceledOrderToRedis(201L)).thenReturn(false);
        assertThat(consumer.consume(view(validJson, Map.of("schemaVersion", "1", "attempt", "0"))))
                .isEqualTo(ConsumeResult.SUCCESS);
        verify(producer).publishRedisSyncWithAttempt(201L, 9L, "sku-9", Duration.ofSeconds(5), 1);

        // 3) Failure on attempt 1 -> schedules 15s delay attempt 2.
        assertThat(consumer.consume(view(validJson, Map.of("schemaVersion", "1", "attempt", "1"))))
                .isEqualTo(ConsumeResult.SUCCESS);
        verify(producer).publishRedisSyncWithAttempt(201L, 9L, "sku-9", Duration.ofSeconds(15), 2);

        // 4) Retry publish throws -> FAILURE.
        doThrow(new IllegalStateException("mq down")).when(producer)
                .publishRedisSyncWithAttempt(201L, 9L, "sku-9", Duration.ofSeconds(30), 3);
        assertThat(consumer.consume(view(validJson, Map.of("schemaVersion", "1", "attempt", "2"))))
                .isEqualTo(ConsumeResult.FAILURE);

        // 5) Exhausted attempt (4) or malformed payload -> FAILURE.
        assertThat(consumer.consume(view(validJson, Map.of("schemaVersion", "1", "attempt", "4"))))
                .isEqualTo(ConsumeResult.FAILURE);
        assertThat(consumer.consume(view("not-valid", Map.of("schemaVersion", "1"))))
                .isEqualTo(ConsumeResult.FAILURE);
        verify(producer, times(3)).publishRedisSyncWithAttempt(anyLong(), anyLong(), anyString(), any(), anyInt());
    }

    private static MessageView view(String body, Map<String, String> properties) {
        MessageView message = mock(MessageView.class);
        when(message.getBody()).thenReturn(ByteBuffer.wrap(body.getBytes(StandardCharsets.UTF_8)));
        when(message.getProperties()).thenReturn(properties);
        return message;
    }
}
