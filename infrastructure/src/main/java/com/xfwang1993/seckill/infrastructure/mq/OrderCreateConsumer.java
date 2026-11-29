package com.xfwang1993.seckill.infrastructure.mq;

import com.xfwang1993.seckill.application.purchase.ProcessOrderCreationUseCase;
import org.apache.rocketmq.client.apis.consumer.ConsumeResult;
import org.apache.rocketmq.client.apis.consumer.MessageListener;
import org.apache.rocketmq.client.apis.message.MessageView;

import java.util.Objects;

/**
 * RocketMQ 5.x concurrent consumer for {@code seckill-order-create} (16 threads/node, T036).
 */
public final class OrderCreateConsumer implements MessageListener {

    private final ProcessOrderCreationUseCase processOrderCreationUseCase;

    public OrderCreateConsumer(ProcessOrderCreationUseCase processOrderCreationUseCase) {
        this.processOrderCreationUseCase = Objects.requireNonNull(processOrderCreationUseCase);
    }

    @Override
    public ConsumeResult consume(MessageView messageView) {
        return MqDelivery.consume(messageView, () -> {
            var event = MqEvents.readOrder(messageView);
            processOrderCreationUseCase.execute(event.command());
        });
    }
}
