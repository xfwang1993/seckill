package com.xfwang1993.seckill.application.port;

import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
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

    /**
     * Batched stock lookup (Redis {@code MGET} in integrations mode) to avoid N+1 RTTs on multi-SKU campaigns (T130).
     */
    default Map<String, Integer> getCurrentStocks(long campaignId, Collection<String> skuIds) {
        Map<String, Integer> result = new LinkedHashMap<>();
        if (skuIds == null) {
            return result;
        }
        for (String skuId : skuIds) {
            getCurrentStock(campaignId, skuId).ifPresent(v -> result.put(skuId, v));
        }
        return result;
    }

    void removeReservation(long campaignId, String skuId, long ticketId);

    List<StaleReservation> findStaleReservations(Instant olderThan);

    int countInFlightReservations(long campaignId, String skuId);

    /**
     * Lists ticket IDs currently recorded in {@code seckill:resv:{campaignId:skuId}} so internal inventory
     * reconciliation distinguishes genuinely uncommitted in-flight reservations from committed-but-uncleaned rows (T101).
     */
    default List<Long> findReservationTicketIds(long campaignId, String skuId) {
        return List.of();
    }
}
