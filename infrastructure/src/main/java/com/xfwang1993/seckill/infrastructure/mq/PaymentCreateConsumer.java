package com.xfwang1993.seckill.infrastructure.mq;

import com.xfwang1993.seckill.application.order.GetOrCreatePaymentUseCase;
import org.apache.rocketmq.client.apis.consumer.ConsumeResult;
import org.apache.rocketmq.client.apis.consumer.MessageListener;
import org.apache.rocketmq.client.apis.message.MessageView;

import java.util.Objects;

/**
 * RocketMQ 5.x delayed self-produce/self-consume consumer for {@code seckill-payment-create}
 * (5s -> 15s -> 30s -> 60s backoff with live DB state pruning, T048).
 */
public final class PaymentCreateConsumer implements MessageListener {

    private static final long[] DELAY_SECONDS = {5L, 15L, 30L, 60L};

    private final GetOrCreatePaymentUseCase getOrCreatePaymentUseCase;
    private final RocketMqPurchaseQueueAdapter producer;

    public PaymentCreateConsumer(
            GetOrCreatePaymentUseCase getOrCreatePaymentUseCase,
            RocketMqPurchaseQueueAdapter producer) {
        this.getOrCreatePaymentUseCase = Objects.requireNonNull(getOrCreatePaymentUseCase);
        this.producer = Objects.requireNonNull(producer);
    }

    @Override
    public ConsumeResult consume(MessageView messageView) {
        return MqDelivery.consume(messageView, () -> {
            long orderId = MqEvents.id(MqEvents.readPayment(messageView).orderId());
            if (!getOrCreatePaymentUseCase.compensateAsync(orderId)) {
                MqDelivery.retry(messageView, DELAY_SECONDS, (delay, attempt) ->
                        producer.publishPaymentCreateWithAttempt(orderId, delay, attempt));
            }
        });
    }
}
