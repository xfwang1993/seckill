package com.xfwang1993.seckill.infrastructure.mq;

import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.application.purchase.ProcessOrderCreationUseCase;
import org.apache.rocketmq.client.apis.consumer.ConsumeResult;
import org.apache.rocketmq.client.apis.consumer.MessageListener;
import org.apache.rocketmq.client.apis.message.MessageView;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;

/**
 * RocketMQ 5.x concurrent consumer for {@code seckill-order-create} (16 threads/node, T036, T135).
 * Emits a structured P0 alert and metric when a message fails on its max delivery attempt (16) and enters DLQ.
 */
public final class OrderCreateConsumer implements MessageListener {

    private static final Logger log = LoggerFactory.getLogger(OrderCreateConsumer.class);
    public static final int DLQ_DELIVERY_ATTEMPT_THRESHOLD = 16;

    private final ProcessOrderCreationUseCase processOrderCreationUseCase;
    private final PurchaseMetricsPort metricsPort;

    public OrderCreateConsumer(ProcessOrderCreationUseCase processOrderCreationUseCase) {
        this(processOrderCreationUseCase, null);
    }

    public OrderCreateConsumer(
            ProcessOrderCreationUseCase processOrderCreationUseCase,
            PurchaseMetricsPort metricsPort) {
        this.processOrderCreationUseCase = Objects.requireNonNull(processOrderCreationUseCase);
        this.metricsPort = metricsPort;
    }

    @Override
    public ConsumeResult consume(MessageView messageView) {
        ConsumeResult result = MqDelivery.consume(messageView, () -> {
            var event = MqEvents.readOrder(messageView);
            processOrderCreationUseCase.execute(event.command());
        });
        if (result == ConsumeResult.FAILURE && messageView != null
                && messageView.getDeliveryAttempt() >= DLQ_DELIVERY_ATTEMPT_THRESHOLD) {
            log.error("event=order_create_dlq_threshold topic={} messageId={} attempt={}",
                    messageView.getTopic(), messageView.getMessageId(), messageView.getDeliveryAttempt());
            if (metricsPort != null) {
                metricsPort.recordReconciliationDiff("internal", "ORDER_CREATE_DLQ", "P0");
            }
        }
        return result;
    }
}
