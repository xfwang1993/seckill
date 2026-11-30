package com.xfwang1993.seckill.integrations;

import com.xfwang1993.seckill.api.common.IngressOverloadFilter;
import com.xfwang1993.seckill.application.port.QuotaReservationPort;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Sheds new purchases when the write database stays unavailable, local MQ delivery lags behind,
 * or cross-node consumer lag/stall leaves unconsumed {@code seckill:resv} reservations older than tolerance (T105).
 * Runs on its own lightweight daemon probe loop decoupled from {@code seckill.scheduler.enabled}.
 */
@Component
@Profile("integrations")
final class PurchaseBackpressure {

    private static final Logger log = LoggerFactory.getLogger(PurchaseBackpressure.class);
    private static final long DEFAULT_TOLERANCE_MILLIS = Duration.ofSeconds(5).toMillis();
    private static final int DEFAULT_STALE_RESV_THRESHOLD = 1;

    private final DataSource database;
    private final IngressOverloadFilter ingress;
    private final QuotaReservationPort quotaReservationPort;
    private final Clock clock;
    private final AtomicLong lastDelayedMessageMillis = new AtomicLong(Long.MIN_VALUE);
    private volatile long toleranceMillis = DEFAULT_TOLERANCE_MILLIS;
    private volatile int staleReservationThreshold = DEFAULT_STALE_RESV_THRESHOLD;
    private long firstDatabaseFailureMillis;
    private ScheduledExecutorService probeExecutor;

    @Autowired
    PurchaseBackpressure(
            DataSource database,
            IngressOverloadFilter ingress,
            QuotaReservationPort quotaReservationPort,
            Clock clock) {
        this.database = database;
        this.ingress = ingress;
        this.quotaReservationPort = quotaReservationPort;
        this.clock = clock;
    }

    PurchaseBackpressure(DataSource database, IngressOverloadFilter ingress, Clock clock) {
        this(database, ingress, null, clock);
    }

    @PostConstruct
    void startProbe() {
        this.probeExecutor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "purchase-backpressure-probe");
            t.setDaemon(true);
            return t;
        });
        this.probeExecutor.scheduleWithFixedDelay(this::probeSafely, 1000L, 1000L, TimeUnit.MILLISECONDS);
    }

    @PreDestroy
    void stopProbe() {
        if (probeExecutor != null) {
            probeExecutor.shutdownNow();
        }
    }

    void updateThresholds(long newToleranceMillis, int newStaleReservationThreshold) {
        this.toleranceMillis = Math.max(500L, newToleranceMillis);
        this.staleReservationThreshold = Math.max(1, newStaleReservationThreshold);
    }

    void observeOrderDelivery(long bornMillis) {
        long now = clock.millis();
        if (bornMillis > 0 && now - bornMillis > toleranceMillis) {
            lastDelayedMessageMillis.set(now);
        }
    }

    private void probeSafely() {
        try {
            probe();
        } catch (RuntimeException ex) {
            log.warn("event=purchase_backpressure_probe_error", ex);
        }
    }

    void probe() {
        long now = clock.millis();
        long tol = this.toleranceMillis;
        boolean available;
        try (Connection connection = database.getConnection()) {
            available = connection.isValid(1);
        } catch (SQLException | RuntimeException ex) {
            available = false;
        }
        if (available) {
            firstDatabaseFailureMillis = 0;
        } else if (firstDatabaseFailureMillis == 0) {
            firstDatabaseFailureMillis = now;
        }
        boolean databaseStalled = !available && now - firstDatabaseFailureMillis >= tol;

        long lastDelayed = lastDelayedMessageMillis.get();
        boolean localDeliveryStalled = lastDelayed != Long.MIN_VALUE && (now - lastDelayed < tol);

        // T105: Cross-node consumer stall & backlog signal via unconsumed seckill:resv entries older than tolerance.
        boolean consumerGroupStalled = false;
        if (quotaReservationPort != null) {
            try {
                Instant olderThan = Instant.ofEpochMilli(now - tol);
                List<QuotaReservationPort.StaleReservation> stale = quotaReservationPort.findStaleReservations(olderThan);
                consumerGroupStalled = stale != null && stale.size() >= staleReservationThreshold;
            } catch (RuntimeException ignored) {
                // Redis outage is already guarded by Redis CircuitBreaker -> SYSTEM_BUSY.
            }
        }

        ingress.setBackpressureCircuitOpen(databaseStalled || localDeliveryStalled || consumerGroupStalled);
    }
}
