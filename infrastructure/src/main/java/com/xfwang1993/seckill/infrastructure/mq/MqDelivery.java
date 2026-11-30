package com.xfwang1993.seckill.infrastructure.mq;

import com.xfwang1993.seckill.infrastructure.observability.MdcPropagator;
import org.apache.rocketmq.client.apis.consumer.ConsumeResult;
import org.apache.rocketmq.client.apis.message.MessageView;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import java.time.Duration;
import java.util.Map;
import java.util.function.BiConsumer;

final class MqDelivery {
    private static final Logger log = LoggerFactory.getLogger(MqDelivery.class);

    private MqDelivery() { }

    static ConsumeResult consume(MessageView message, Runnable handle) {
        Map<String, String> previous = MDC.getCopyOfContextMap();
        try {
            Map<String, String> properties = message.getProperties();
            String trace = properties.get(RocketMqPurchaseQueueAdapter.PROP_TRACE_ID);
            String span = properties.get(RocketMqPurchaseQueueAdapter.PROP_SPAN_ID);
            MDC.put(MdcPropagator.TRACE_ID, trace == null || trace.isBlank() ? MdcPropagator.newId() : trace);
            MDC.put(MdcPropagator.SPAN_ID, span == null || span.isBlank() ? MdcPropagator.newId().substring(0, 16) : span);
            handle.run();
            return ConsumeResult.SUCCESS;
        } catch (RuntimeException ex) {
            // Parsing errors may contain raw payloads. Log the delivery identifiers for DLQ diagnosis.
            log.warn("event=mq_consume_failed topic={} messageId={} failureType={}",
                    message.getTopic(), message.getMessageId(), ex.getClass().getSimpleName());
            return ConsumeResult.FAILURE;
        } finally {
            if (previous == null) {
                MDC.clear();
            } else {
                MDC.setContextMap(previous);
            }
        }
    }

    /** The current delivery can be acknowledged only after its successor was confirmed by the broker. */
    static void retry(MessageView message, long[] delays, BiConsumer<Duration, Integer> republish) {
        int attempt = Integer.parseInt(message.getProperties().getOrDefault(RocketMqPurchaseQueueAdapter.PROP_ATTEMPT, "0"));
        if (attempt < 0 || attempt >= delays.length) {
            // Return FAILURE to let the broker apply its own max attempts and DLQ policy.
            throw new IllegalStateException("Delayed retry budget exhausted");
        }
        republish.accept(Duration.ofSeconds(delays[attempt]), attempt + 1);
    }
}
