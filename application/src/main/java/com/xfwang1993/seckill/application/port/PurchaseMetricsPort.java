package com.xfwang1993.seckill.application.port;

import java.time.Duration;
import java.time.Instant;

/**
 * Application-boundary observability port implemented via Micrometer in {@code infrastructure}
 * (strictly finite-cardinality tags per docs/implementation-standards.md §4 and F3).
 */
public interface PurchaseMetricsPort {

    void recordPurchaseRequest(String result, String reason);

    void recordPurchaseDuration(String result, Duration duration);

    void recordPurchaseFinalized(boolean succeeded);

    void recordRpcDuration(String service, String method, String status, Duration duration);

    void updateBacklogGauge(String queue, long count);

    void recordInvariantViolation(String type);

    void recordReconciliationDiff(String domain, String diffType, String severity);

    void recordCallbackRejected(String reason);

    void recordLocalFaultRejection(long campaignId, String skuId, Instant occurredAt);
}
