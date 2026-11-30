package com.xfwang1993.seckill.infrastructure.mq;

import com.xfwang1993.seckill.application.order.CancelOrderUseCase;
import org.apache.rocketmq.client.apis.consumer.ConsumeResult;
import org.apache.rocketmq.client.apis.consumer.MessageListener;
import org.apache.rocketmq.client.apis.message.MessageView;

import java.util.Objects;

/**
 * RocketMQ 5.x delayed self-produce/self-consume consumer for {@code seckill-redis-sync}
 * verifying {@code status='CANCELED' AND redis_synced=0} before calling {@code stock_restore.lua} (T055).
 */
public final class RedisSyncConsumer implements MessageListener {

    private static final long[] DELAY_SECONDS = {5L, 15L, 30L, 60L};

    private final CancelOrderUseCase cancelOrderUseCase;
    private final RocketMqPurchaseQueueAdapter producer;

    public RedisSyncConsumer(CancelOrderUseCase cancelOrderUseCase, RocketMqPurchaseQueueAdapter producer) {
        this.cancelOrderUseCase = Objects.requireNonNull(cancelOrderUseCase);
        this.producer = Objects.requireNonNull(producer);
    }

    @Override
    public ConsumeResult consume(MessageView messageView) {
        return MqDelivery.consume(messageView, () -> {
            var event = MqEvents.readRedis(messageView);
            long orderId = MqEvents.id(event.orderId());
            long campaignId = MqEvents.id(event.campaignId());
            String skuId = MqEvents.required(event.skuId());
            if (!cancelOrderUseCase.syncCanceledOrderToRedis(orderId)) {
                MqDelivery.retry(messageView, DELAY_SECONDS, (delay, attempt) ->
                        producer.publishRedisSyncWithAttempt(orderId, campaignId, skuId, delay, attempt));
            }
        });
    }
}
