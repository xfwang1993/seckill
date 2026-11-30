package com.xfwang1993.seckill.integrations;

import com.xfwang1993.seckill.api.common.IngressOverloadFilter;
import com.xfwang1993.seckill.application.port.QuotaReservationPort;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.sql.Connection;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Verifies T105: PurchaseBackpressure opens on consumer-group stall (zero locally delivered messages,
 * cross-node stale reservations), closes upon drain/recovery, and honors dynamic threshold updates.
 */
class PurchaseBackpressureIT {

    @Test
    void detectsZeroDeliveryConsumerStallViaStaleReservationsAndRecoversWhenDrained() throws Exception {
        DataSource ds = mock(DataSource.class);
        Connection conn = mock(Connection.class);
        when(ds.getConnection()).thenReturn(conn);
        when(conn.isValid(1)).thenReturn(true);

        IngressOverloadFilter ingress = new IngressOverloadFilter(true, 100, 100, 10, 10, null);
        QuotaReservationPort quota = mock(QuotaReservationPort.class);

        AtomicReference<Instant> now = new AtomicReference<>(Instant.parse("2026-11-30T10:00:00Z"));
        Clock clock = new Clock() {
            @Override public ZoneOffset getZone() { return ZoneOffset.UTC; }
            @Override public Clock withZone(java.time.ZoneId z) { return this; }
            @Override public Instant instant() { return now.get(); }
        };

        PurchaseBackpressure backpressure = new PurchaseBackpressure(ds, ingress, quota, clock);

        // Initial healthy state with zero stale reservations and epoch-safe lastDelayedMessageMillis -> circuit CLOSED.
        when(quota.findStaleReservations(any())).thenReturn(List.of());
        backpressure.probe();
        assertFalse(ingress.isBackpressureCircuitOpen());

        // Consumer group completely stalled (zero observeOrderDelivery calls!), 2 stale reservations across cluster -> circuit OPEN!
        var stale1 = new QuotaReservationPort.StaleReservation(1L, "sku-1", 10L, "u1", now.get().minusSeconds(8));
        var stale2 = new QuotaReservationPort.StaleReservation(1L, "sku-1", 11L, "u2", now.get().minusSeconds(7));
        when(quota.findStaleReservations(any())).thenReturn(List.of(stale1, stale2));
        backpressure.probe();
        assertTrue(ingress.isBackpressureCircuitOpen());

        // Raise threshold to 3 -> 2 stale reservations below threshold -> circuit CLOSED.
        backpressure.updateThresholds(5000L, 3);
        backpressure.probe();
        assertFalse(ingress.isBackpressureCircuitOpen());

        // Lower threshold back to 1 -> opens again; drain reservations -> closes.
        backpressure.updateThresholds(5000L, 1);
        backpressure.probe();
        assertTrue(ingress.isBackpressureCircuitOpen());

        when(quota.findStaleReservations(any())).thenReturn(List.of());
        backpressure.probe();
        assertFalse(ingress.isBackpressureCircuitOpen());
    }
}
