package com.xfwang1993.seckill.infrastructure.mq;

import com.xfwang1993.seckill.domain.audit.AuditEvent;
import com.xfwang1993.seckill.domain.audit.AuditEventRepository;
import org.apache.rocketmq.client.apis.ClientException;
import org.apache.rocketmq.client.apis.consumer.ConsumeResult;
import org.apache.rocketmq.client.apis.consumer.MessageListener;
import org.apache.rocketmq.client.apis.consumer.SimpleConsumer;
import org.apache.rocketmq.client.apis.message.MessageView;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * RocketMQ 5.x batch consumer for {@code seckill-audit-event} (T036, T119).
 *
 * <p>In production {@code integrations} mode, runs over a RocketMQ 5.x {@link SimpleConsumer} pulling
 * up to 500 messages (or flushing within 500ms at low traffic), persisting in one {@code INSERT IGNORE}
 * batch via {@link AuditEventRepository#saveBatchIgnore}, and acknowledging messages strictly AFTER
 * durable DB persistence succeeds. Also retains {@link MessageListener} for single-message direct tests.
 */
public final class AuditEventBatchConsumer implements MessageListener {

    private static final Logger log = LoggerFactory.getLogger(AuditEventBatchConsumer.class);
    public static final int DEFAULT_BATCH_SIZE = 500;
    public static final Duration DEFAULT_FLUSH_WINDOW = Duration.ofMillis(500);
    private static final int MAX_RECEIVE_CHUNK = 32;
    private static final Duration INVISIBLE_DURATION = Duration.ofSeconds(30);
    private static final int LISTENER_FLUSH_WAIT_MILLIS = 20;

    private final AuditEventRepository auditEventRepository;
    private record Pending(AuditEvent event, CompletableFuture<Void> persisted) {}
    private record DecodedMessage(MessageView view, AuditEvent event) {}

    private final ConcurrentLinkedQueue<Pending> buffer = new ConcurrentLinkedQueue<>();
    private final AtomicInteger bufferedCount = new AtomicInteger(0);

    public AuditEventBatchConsumer(AuditEventRepository auditEventRepository) {
        this.auditEventRepository = Objects.requireNonNull(auditEventRepository);
    }

    /**
     * Pulls up to {@code maxBatchSize} messages from {@link SimpleConsumer} within {@code flushWindow},
     * persists all decoded events in ONE {@code saveBatchIgnore} DB round-trip, and ACKs each message
     * strictly AFTER DB persistence succeeds (T119).
     *
     * @return number of persisted and acknowledged audit events in this batch
     */
    public int pollAndPersistBatch(SimpleConsumer consumer, int maxBatchSize, Duration flushWindow) throws ClientException {
        int targetSize = Math.max(1, maxBatchSize);
        long deadlineNanos = System.nanoTime() + Math.max(1L, flushWindow.toNanos());
        List<DecodedMessage> collected = new ArrayList<>(Math.min(targetSize, DEFAULT_BATCH_SIZE));

        while (collected.size() < targetSize) {
            int remaining = targetSize - collected.size();
            int chunk = Math.min(MAX_RECEIVE_CHUNK, remaining);
            List<MessageView> views = consumer.receive(chunk, INVISIBLE_DURATION);
            if (views == null || views.isEmpty()) {
                break;
            }
            for (MessageView view : views) {
                try {
                    AuditEvent event = MqEvents.readAudit(view).event();
                    collected.add(new DecodedMessage(view, event));
                } catch (RuntimeException badMsg) {
                    log.warn("event=audit_message_decode_failed messageId={}", view.getMessageId(), badMsg);
                }
            }
            if (views.size() < chunk || System.nanoTime() >= deadlineNanos) {
                break;
            }
        }

        if (collected.isEmpty()) {
            return 0;
        }

        List<AuditEvent> events = collected.stream().map(DecodedMessage::event).toList();
        // Persist the entire batch BEFORE acknowledging any message; failure leaves messages unacked for redelivery + INSERT IGNORE dedup.
        auditEventRepository.saveBatchIgnore(events);

        int acked = 0;
        for (DecodedMessage item : collected) {
            try {
                consumer.ack(item.view());
                acked++;
            } catch (ClientException ex) {
                // Already persisted in DB; redelivery will be safely deduplicated by INSERT IGNORE.
                log.warn("event=audit_message_ack_failed messageId={}", item.view().getMessageId(), ex);
            }
        }
        return acked;
    }

    public int pollAndPersistBatch(SimpleConsumer consumer) throws ClientException {
        return pollAndPersistBatch(consumer, DEFAULT_BATCH_SIZE, DEFAULT_FLUSH_WINDOW);
    }

    @Override
    public ConsumeResult consume(MessageView messageView) {
        return MqDelivery.consume(messageView, () -> persistAndAwait(MqEvents.readAudit(messageView).event()));
    }

    private void persistAndAwait(AuditEvent event) {
        Pending pending = new Pending(event, new CompletableFuture<>());
        buffer.add(pending);
        if (bufferedCount.incrementAndGet() >= DEFAULT_BATCH_SIZE) {
            flush();
        }
        try {
            try {
                pending.persisted().get(LISTENER_FLUSH_WAIT_MILLIS, TimeUnit.MILLISECONDS);
            } catch (TimeoutException timeout) {
                flush();
                pending.persisted().get();
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Audit persistence interrupted", ex);
        } catch (ExecutionException ex) {
            throw new IllegalStateException("Audit batch persistence failed", ex.getCause());
        }
    }

    public synchronized void flush() {
        List<Pending> batch = new ArrayList<>(DEFAULT_BATCH_SIZE);
        Pending item;
        while (batch.size() < DEFAULT_BATCH_SIZE && (item = buffer.poll()) != null) {
            bufferedCount.decrementAndGet();
            batch.add(item);
        }
        if (!batch.isEmpty()) {
            try {
                auditEventRepository.saveBatchIgnore(batch.stream().map(Pending::event).toList());
                batch.forEach(entry -> entry.persisted().complete(null));
            } catch (RuntimeException ex) {
                batch.forEach(entry -> entry.persisted().completeExceptionally(ex));
            }
        }
    }
}
