package com.xfwang1993.seckill.infrastructure.observability;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.domain.audit.AuditEvent;
import com.xfwang1993.seckill.domain.audit.AuditEventRepository;
import com.xfwang1993.seckill.domain.audit.AuditEventType;
import com.xfwang1993.seckill.domain.shared.IdGenerator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.List;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Micrometer implementation of {@link PurchaseMetricsPort} with strictly finite-cardinality tags
 * (docs/implementation-standards.md §4, NFR-14, F3).
 */
public final class MicrometerPurchaseMetricsAdapter implements PurchaseMetricsPort, AutoCloseable {

    private static final Duration[] PURCHASE_SLO_BUCKETS = {
            Duration.ofMillis(10),
            Duration.ofMillis(25),
            Duration.ofMillis(50),
            Duration.ofMillis(100),
            Duration.ofMillis(200),
            Duration.ofMillis(500),
            Duration.ofMillis(1000)
    };

    private final MeterRegistry meterRegistry;
    private final Map<String, AtomicLong> backlogGauges = new ConcurrentHashMap<>();
    private record SkuFault(long campaignId, String skuId, long minute) {}
    private static final Logger log = LoggerFactory.getLogger(MicrometerPurchaseMetricsAdapter.class);
    private final AuditEventRepository audits;
    private final IdGenerator ids;
    private final Cache<SkuFault, AuditEvent> pendingFaults = Caffeine.newBuilder().maximumSize(50_000).build();
    private final AtomicBoolean writerStarted = new AtomicBoolean();
    private final ScheduledExecutorService faultWriter = Executors.newSingleThreadScheduledExecutor(
            Thread.ofPlatform().daemon().name("seckill-fault-audit").factory());

    public MicrometerPurchaseMetricsAdapter(MeterRegistry meterRegistry, AuditEventRepository audits, IdGenerator ids) {
        this.audits = Objects.requireNonNull(audits);
        this.ids = Objects.requireNonNull(ids);
        this.meterRegistry = Objects.requireNonNull(meterRegistry, "meterRegistry must not be null");
        for (String queue : new String[]{"timeout_verify", "payment_create", "channel_deduct", "refund", "redis_sync", "reservation_stale"}) {
            getOrRegisterBacklogGauge(queue);
        }
    }

    @Override
    public void recordPurchaseRequest(String result, String reason) {
        Counter.builder("seckill.purchase.requests")
                .tag("result", sanitizeTag(result))
                .tag("reason", sanitizeTag(reason))
                .register(meterRegistry)
                .increment();
    }

    @Override
    public void recordPurchaseDuration(String result, Duration duration) {
        Timer.builder("seckill.purchase.duration")
                .tag("result", sanitizeTag(result))
                .serviceLevelObjectives(PURCHASE_SLO_BUCKETS)
                .register(meterRegistry)
                .record(duration);
    }

    @Override
    public void recordPurchaseFinalized(boolean succeeded) {
        Counter.builder("seckill.purchase.finalized")
                .tag("result", succeeded ? "succeeded" : "failed")
                .register(meterRegistry)
                .increment();
    }

    @Override
    public void recordRpcDuration(String service, String method, String status, Duration duration) {
        Timer.builder("seckill.rpc.client.duration")
                .tag("service", sanitizeTag(service))
                .tag("method", sanitizeTag(method))
                .tag("status", sanitizeTag(status))
                .register(meterRegistry)
                .record(duration);
    }

    @Override
    public void updateBacklogGauge(String queue, long count) {
        getOrRegisterBacklogGauge(sanitizeTag(queue)).set(Math.max(0L, count));
    }

    @Override
    public void recordInvariantViolation(String type) {
        Counter.builder("seckill.invariant.violation")
                .tag("type", sanitizeTag(type))
                .register(meterRegistry)
                .increment();
    }

    @Override
    public void recordReconciliationDiff(String domain, String diffType, String severity) {
        Counter.builder("seckill.reconciliation.diff")
                .tag("domain", sanitizeTag(domain))
                .tag("diff_type", sanitizeTag(diffType))
                .tag("severity", sanitizeTag(severity))
                .register(meterRegistry)
                .increment();
    }

    @Override
    public void recordCallbackRejected(String reason) {
        Counter.builder("seckill.security.callback_rejected")
                .tag("reason", sanitizeTag(reason))
                .register(meterRegistry)
                .increment();
    }

    @Override
    public void recordLocalFaultRejection(long campaignId, String skuId, Instant occurredAt) {
        pendingFaults.get(new SkuFault(campaignId, skuId, occurredAt.getEpochSecond() / 60), key -> {
            long id = ids.nextId();
            return new AuditEvent(id, campaignId, skuId, 0, "system", AuditEventType.LOCAL_FAULT_REJECTION,
                    0, Long.toString(id), null, "PURCHASE", occurredAt);
        });
        if (writerStarted.compareAndSet(false, true)) {
            faultWriter.scheduleWithFixedDelay(this::flushFaults, 5, 5, TimeUnit.SECONDS);
        }
    }

    // Never perform database I/O on the rejection path. Retain failed batches through a DB outage.
    public void flushFaults() {
        var batch = pendingFaults.asMap().entrySet().stream().limit(500).map(Map.Entry::copyOf).toList();
        if (batch.isEmpty()) return;
        try {
            List<AuditEvent> events = batch.stream().map(Map.Entry::getValue).toList();
            audits.saveBatchIgnore(events);
            batch.forEach(entry -> pendingFaults.asMap().remove(entry.getKey(), entry.getValue()));
        } catch (RuntimeException ex) {
            log.warn("event=fault_audit_deferred batchSize={}", batch.size(), ex);
        }
    }

    @Override
    public void close() {
        faultWriter.shutdownNow();
        flushFaults();
    }

    private AtomicLong getOrRegisterBacklogGauge(String queue) {
        return backlogGauges.computeIfAbsent(queue, q -> {
            AtomicLong holder = new AtomicLong(0);
            Gauge.builder("seckill.backlog.tasks", holder, AtomicLong::get)
                    .tag("queue", q)
                    .register(meterRegistry);
            return holder;
        });
    }

    private static String sanitizeTag(String value) {
        return (value == null || value.isBlank()) ? "unknown" : value.trim();
    }
}
