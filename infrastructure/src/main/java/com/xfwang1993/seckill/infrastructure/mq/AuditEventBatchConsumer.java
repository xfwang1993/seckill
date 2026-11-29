package com.xfwang1993.seckill.infrastructure.mq;

import com.xfwang1993.seckill.domain.audit.AuditEvent;
import com.xfwang1993.seckill.domain.audit.AuditEventRepository;
import org.apache.rocketmq.client.apis.consumer.ConsumeResult;
import org.apache.rocketmq.client.apis.consumer.MessageListener;
import org.apache.rocketmq.client.apis.message.MessageView;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * RocketMQ 5.x batch consumer for {@code seckill-audit-event} flushing 500 rows or on periodic timer
 * via {@code INSERT IGNORE} (T036).
 */
public final class AuditEventBatchConsumer implements MessageListener {

    private static final int BATCH_SIZE = 500;
    // Eight synchronous listeners wait for the INSERT. Flush small batches early to keep them available.
    private static final int FLUSH_WAIT_MILLIS = 20;

    private final AuditEventRepository auditEventRepository;
    private record Pending(AuditEvent event, CompletableFuture<Void> persisted) {}

    private final ConcurrentLinkedQueue<Pending> buffer = new ConcurrentLinkedQueue<>();
    private final AtomicInteger bufferedCount = new AtomicInteger(0);

    public AuditEventBatchConsumer(AuditEventRepository auditEventRepository) {
        this.auditEventRepository = Objects.requireNonNull(auditEventRepository);
    }

    @Override
    public ConsumeResult consume(MessageView messageView) {
        return MqDelivery.consume(messageView, () -> persistAndAwait(MqEvents.readAudit(messageView).event()));
    }

    private void persistAndAwait(AuditEvent event) {
        Pending pending = new Pending(event, new CompletableFuture<>());
        buffer.add(pending);
        if (bufferedCount.incrementAndGet() >= BATCH_SIZE) {
            flush();
        }
        try {
            try {
                pending.persisted().get(FLUSH_WAIT_MILLIS, TimeUnit.MILLISECONDS);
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
        List<Pending> batch = new ArrayList<>(BATCH_SIZE);
        Pending item;
        while (batch.size() < BATCH_SIZE && (item = buffer.poll()) != null) {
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
