package com.xfwang1993.seckill.application.port;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.OptionalInt;

/**
 * Outbound port for atomic Redis stock pre-deduction, reservation ledger ({@code seckill:resv}),
 * crash rollback, cancel restoration, T-5m warm-up, and reconciliation drift adjustment (data-model.md §4).
 */
public interface QuotaReservationPort {

    record ReserveResult(boolean reserved, int remainingAfter) {
    }

    record RestoreResult(boolean restored, int stockAfter) {
    }

    record StaleReservation(long campaignId, String skuId, long ticketId, String userId, Instant reservedAt) {
    }

    ReserveResult reserveStock(long campaignId, String skuId, long ticketId, String userId, Instant now);

    long rollbackReservation(long campaignId, String skuId, long ticketId);

    RestoreResult restoreCanceledStock(long campaignId, String skuId, long orderId, int totalStock);

    void warmupStock(long campaignId, String skuId, int totalStock, Duration ttl);

    /** Repair only the observed reservation snapshot, leaving intervening writes untouched. */
    boolean reconcileStock(long campaignId, String skuId, int observedStock, int observedInFlight, int mysqlRemaining);

    OptionalInt getCurrentStock(long campaignId, String skuId);

    void removeReservation(long campaignId, String skuId, long ticketId);

    List<StaleReservation> findStaleReservations(Instant olderThan);

    int countInFlightReservations(long campaignId, String skuId);
}
