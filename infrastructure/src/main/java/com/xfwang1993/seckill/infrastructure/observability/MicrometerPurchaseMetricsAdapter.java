package com.xfwang1993.seckill.infrastructure.observability;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.application.reconciliation.ReconcileInternalInventoryUseCase;
import com.xfwang1993.seckill.domain.audit.AuditEvent;
import com.xfwang1993.seckill.domain.audit.AuditEventRepository;
import com.xfwang1993.seckill.domain.audit.AuditEventType;
import com.xfwang1993.seckill.domain.shared.IdGenerator;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Micrometer implementation of {@link PurchaseMetricsPort} with strictly finite-cardinality tags,
 * fault-isolated registry reporting (T135), and crash-resilient counted local-fault rejection evidence (T104)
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

    private static final Logger log = LoggerFactory.getLogger(MicrometerPurchaseMetricsAdapter.class);

    private record SkuFaultKey(long campaignId, String skuId, long minute) {
    }

    private static final class FaultBucket {
        final Instant firstOccurredAt;
        final AtomicLong pendingCount = new AtomicLong(0);

        FaultBucket(Instant firstOccurredAt) {
            this.firstOccurredAt = firstOccurredAt;
        }
    }

    private final MeterRegistry meterRegistry;
    private final Map<String, AtomicLong> backlogGauges = new ConcurrentHashMap<>();
    private final AuditEventRepository audits;
    private final IdGenerator ids;
    private final Cache<SkuFaultKey, FaultBucket> pendingFaults = Caffeine.newBuilder().maximumSize(50_000).build();
    private final AtomicBoolean writerStarted = new AtomicBoolean();
    private final ScheduledExecutorService faultWriter = Executors.newSingleThreadScheduledExecutor(
            Thread.ofPlatform().daemon().name("seckill-fault-audit").factory());

    public MicrometerPurchaseMetricsAdapter(MeterRegistry meterRegistry, AuditEventRepository audits, IdGenerator ids) {
        this.audits = Objects.requireNonNull(audits);
        this.ids = Objects.requireNonNull(ids);
        this.meterRegistry = Objects.requireNonNull(meterRegistry, "meterRegistry must not be null");
        for (String queue : new String[]{
                "timeout_verify", "payment_create", "channel_deduct", "refund",
                "redis_sync", "reservation_stale", "payment_notify"
        }) {
            getOrRegisterBacklogGauge(queue);
        }
    }

    @Override
    public void recordPurchaseRequest(String result, String reason) {
        runMetricSafely(() -> Counter.builder("seckill.purchase.requests")
                .tag("result", sanitizeTag(result))
                .tag("reason", sanitizeTag(reason))
                .register(meterRegistry)
                .increment());
    }

    @Override
    public void recordPurchaseDuration(String result, Duration duration) {
        if (duration == null) {
            return;
        }
        runMetricSafely(() -> Timer.builder("seckill.purchase.duration")
                .tag("result", sanitizeTag(result))
                .serviceLevelObjectives(PURCHASE_SLO_BUCKETS)
                .register(meterRegistry)
                .record(duration));
    }

    @Override
    public void recordPurchaseFinalized(boolean succeeded) {
        runMetricSafely(() -> Counter.builder("seckill.purchase.finalized")
                .tag("result", succeeded ? "succeeded" : "failed")
                .register(meterRegistry)
                .increment());
    }

    @Override
    public void recordRpcDuration(String service, String method, String status, Duration duration) {
        if (duration == null) {
            return;
        }
        runMetricSafely(() -> Timer.builder("seckill.rpc.client.duration")
                .tag("service", sanitizeTag(service))
                .tag("method", sanitizeTag(method))
                .tag("status", sanitizeTag(status))
                .register(meterRegistry)
                .record(duration));
    }

    @Override
    public void updateBacklogGauge(String queue, long count) {
        runMetricSafely(() -> getOrRegisterBacklogGauge(sanitizeTag(queue)).set(Math.max(0L, count)));
    }

    @Override
    public void recordInvariantViolation(String type) {
        runMetricSafely(() -> Counter.builder("seckill.invariant.violation")
                .tag("type", sanitizeTag(type))
                .register(meterRegistry)
                .increment());
    }

    @Override
    public void recordReconciliationDiff(String domain, String diffType, String severity) {
        runMetricSafely(() -> Counter.builder("seckill.reconciliation.diff")
                .tag("domain", sanitizeTag(domain))
                .tag("diff_type", sanitizeTag(diffType))
                .tag("severity", sanitizeTag(severity))
                .register(meterRegistry)
                .increment());
    }

    @Override
    public void recordCallbackRejected(String reason) {
        runMetricSafely(() -> Counter.builder("seckill.security.callback_rejected")
                .tag("reason", sanitizeTag(reason))
                .register(meterRegistry)
                .increment());
    }

    @Override
    public void recordLocalFaultRejection(long campaignId, String skuId, Instant occurredAt) {
        if (campaignId <= 0 || occurredAt == null) {
            return;
        }
        String normalizedSku = (skuId == null || skuId.isBlank())
                ? ReconcileInternalInventoryUseCase.CAMPAIGN_SCOPE_SKU_MARKER
                : skuId.trim();
        SkuFaultKey key = new SkuFaultKey(campaignId, normalizedSku, occurredAt.getEpochSecond() / 60);
        AtomicBoolean newlyCreated = new AtomicBoolean(false);
        FaultBucket bucket = pendingFaults.get(key, k -> {
            newlyCreated.set(true);
            return new FaultBucket(occurredAt);
        });
        if (bucket != null) {
            bucket.pendingCount.incrementAndGet();
        }
        if (writerStarted.compareAndSet(false, true)) {
            // T104: 1-second flush cadence reduces crash loss window while keeping DB I/O strictly off the hot path.
            faultWriter.scheduleWithFixedDelay(this::flushFaults, 1, 1, TimeUnit.SECONDS);
        } else if (newlyCreated.get()) {
            // Trigger rapid asynchronous flush on first rejection in a new window for crash resilience.
            try {
                faultWriter.execute(this::flushFaults);
            } catch (RuntimeException ignored) {
                // Executor shutting down; close() flushes synchronously.
            }
        }
    }

    /**
     * Persists accumulated local-fault rejection counts in batch without ever blocking hot-path rejection.
     * Retains counts in memory across DB outages so evidence survives once DB recovers (T104).
     */
    public void flushFaults() {
        Map<String, String> prev = MDC.getCopyOfContextMap();
        MDC.put("traceId", "fault-flush-" + UUID.randomUUID().toString().replace("-", "").substring(0, 12));
        MDC.put("spanId", UUID.randomUUID().toString().replace("-", "").substring(0, 12));
        try {
            List<Map.Entry<SkuFaultKey, Long>> drained = new ArrayList<>();
            List<AuditEvent> events = new ArrayList<>();
            for (Map.Entry<SkuFaultKey, FaultBucket> entry : pendingFaults.asMap().entrySet()) {
                if (events.size() >= 500) {
                    break;
                }
                FaultBucket bucket = entry.getValue();
                long count = bucket.pendingCount.getAndSet(0L);
                if (count <= 0L) {
                    continue;
                }
                SkuFaultKey key = entry.getKey();
                long eventId = ids.nextId();
                events.add(new AuditEvent(
                        eventId,
                        key.campaignId(),
                        key.skuId(),
                        0L,
                        "system",
                        AuditEventType.LOCAL_FAULT_REJECTION,
                        0,
                        Long.toString(eventId),
                        "count=" + count,
                        "PURCHASE",
                        bucket.firstOccurredAt
                ));
                drained.add(Map.entry(key, count));
            }
            if (events.isEmpty()) {
                return;
            }
            try {
                audits.saveBatchIgnore(events);
                for (Map.Entry<SkuFaultKey, Long> item : drained) {
                    FaultBucket bucket = pendingFaults.getIfPresent(item.getKey());
                    if (bucket != null && bucket.pendingCount.get() == 0L) {
                        pendingFaults.asMap().remove(item.getKey(), bucket);
                    }
                }
            } catch (RuntimeException ex) {
                // Restore counts so the next flush persists them once DB recovers.
                for (Map.Entry<SkuFaultKey, Long> item : drained) {
                    FaultBucket bucket = pendingFaults.get(item.getKey(), k -> new FaultBucket(Instant.now()));
                    if (bucket != null) {
                        bucket.pendingCount.addAndGet(item.getValue());
                    }
                }
                log.warn("event=fault_audit_deferred batchSize={}", events.size(), ex);
            }
        } finally {
            if (prev == null || prev.isEmpty()) {
                MDC.clear();
            } else {
                MDC.setContextMap(prev);
            }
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

    private static void runMetricSafely(Runnable metricOp) {
        try {
            metricOp.run();
        } catch (RuntimeException ex) {
            log.warn("event=metrics_report_failed", ex);
        }
    }

    private static String sanitizeTag(String value) {
        return (value == null || value.isBlank()) ? "unknown" : value.trim();
    }
}
