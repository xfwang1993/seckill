package com.xfwang1993.seckill.integrations;

import com.xfwang1993.seckill.api.common.IngressOverloadFilter;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;

/** Shed new purchases when the write database stays unavailable or order-create delivery falls behind. */
@Component
@Profile("integrations")
final class PurchaseBackpressure {
    private static final long TOLERANCE_MILLIS = Duration.ofSeconds(5).toMillis();
    private final DataSource database;
    private final IngressOverloadFilter ingress;
    private final Clock clock;
    private final AtomicLong lastDelayedMessageMillis = new AtomicLong();
    private long firstDatabaseFailureMillis;

    PurchaseBackpressure(DataSource database, IngressOverloadFilter ingress, Clock clock) {
        this.database = database;
        this.ingress = ingress;
        this.clock = clock;
    }

    void observeOrderDelivery(long bornMillis) {
        long now = clock.millis();
        if (bornMillis > 0 && now - bornMillis > TOLERANCE_MILLIS) {
            lastDelayedMessageMillis.set(now);
        }
    }

    @Scheduled(fixedDelay = 1000)
    void probe() {
        long now = clock.millis();
        boolean available;
        try (Connection connection = database.getConnection()) {
            available = connection.isValid(1);
        } catch (SQLException ex) {
            available = false;
        }
        if (available) {
            firstDatabaseFailureMillis = 0;
        } else if (firstDatabaseFailureMillis == 0) {
            firstDatabaseFailureMillis = now;
        }
        boolean databaseStalled = !available && now - firstDatabaseFailureMillis >= TOLERANCE_MILLIS;
        boolean brokerStalled = now - lastDelayedMessageMillis.get() < TOLERANCE_MILLIS;
        ingress.setBackpressureCircuitOpen(databaseStalled || brokerStalled);
    }
}
