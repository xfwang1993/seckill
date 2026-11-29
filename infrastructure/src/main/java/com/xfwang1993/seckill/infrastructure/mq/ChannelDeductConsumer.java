package com.xfwang1993.seckill.infrastructure.mq;

import com.xfwang1993.seckill.application.order.DeductChannelInventoryUseCase;
import org.apache.rocketmq.client.apis.consumer.ConsumeResult;
import org.apache.rocketmq.client.apis.consumer.MessageListener;
import org.apache.rocketmq.client.apis.message.MessageView;

import java.time.Instant;
import java.util.Objects;

/**
 * RocketMQ 5.x delayed self-produce/self-consume consumer for {@code seckill-channel-deduct}
 * (2s -> 5s -> 15s -> 30s -> 60s backoff; backed by sparse scan on DLQ/MQ outage, T061, AC-27).
 */
public final class ChannelDeductConsumer implements MessageListener {

    private static final long[] DELAY_SECONDS = {2L, 5L, 15L, 30L, 60L};

    private final DeductChannelInventoryUseCase deductChannelInventoryUseCase;
    private final RocketMqPurchaseQueueAdapter producer;

    public ChannelDeductConsumer(
            DeductChannelInventoryUseCase deductChannelInventoryUseCase,
            RocketMqPurchaseQueueAdapter producer) {
        this.deductChannelInventoryUseCase = Objects.requireNonNull(deductChannelInventoryUseCase);
        this.producer = Objects.requireNonNull(producer);
    }

    @Override
    public ConsumeResult consume(MessageView messageView) {
        return MqDelivery.consume(messageView, () -> {
            var event = MqEvents.readChannel(messageView);
            if (event.quantity() != 1) {
                throw new IllegalArgumentException("Channel deduction quantity must equal one");
            }
            long orderId = MqEvents.id(event.orderId());
            long campaignId = MqEvents.id(event.campaignId());
            String skuId = MqEvents.required(event.skuId());
            if (!deductChannelInventoryUseCase.executeForOrder(orderId)) {
                MqDelivery.retry(messageView, DELAY_SECONDS, (delay, attempt) ->
                        producer.publishChannelDeductWithAttempt(orderId, campaignId, skuId,
                                Instant.ofEpochMilli(event.paidAtEpochMs()), delay, attempt));
            }
        });
    }
}
