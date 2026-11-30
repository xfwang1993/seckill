package com.xfwang1993.seckill.infrastructure.observability;

import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.application.port.QuotaReservationPort;
import com.xfwang1993.seckill.domain.order.RefundRecordRepository;
import com.xfwang1993.seckill.domain.order.SeckillOrderRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.function.LongSupplier;

/**
 * Dedicated <=10s (scheduled every 5s) true-COUNT backlog metrics sampler (NFR-14, T114).
 * Decouples backlog gauge freshness from 15s compensation cadence and reports exact full counts
 * instead of truncated 200-row page sizes.
 */
public final class BacklogMetricsSampler {

    private static final Logger log = LoggerFactory.getLogger(BacklogMetricsSampler.class);
    private static final Duration ASYNC_COOLDOWN = Duration.ofSeconds(10);
    private static final Duration STALE_RESERVATION_THRESHOLD = Duration.ofSeconds(5);

    private final SeckillOrderRepository orderRepository;
    private final RefundRecordRepository refundRepository;
    private final QuotaReservationPort quotaReservationPort;
    private final PurchaseMetricsPort metricsPort;
    private final Clock clock;

    public BacklogMetricsSampler(
            SeckillOrderRepository orderRepository,
            RefundRecordRepository refundRepository,
            QuotaReservationPort quotaReservationPort,
            PurchaseMetricsPort metricsPort,
            Clock clock) {
        this.orderRepository = Objects.requireNonNull(orderRepository);
        this.refundRepository = Objects.requireNonNull(refundRepository);
        this.quotaReservationPort = Objects.requireNonNull(quotaReservationPort);
        this.metricsPort = Objects.requireNonNull(metricsPort);
        this.clock = Objects.requireNonNull(clock);
    }

    public void sampleNow() {
        MdcBatchSupport.runInBatch("backlog-sampler", () -> {
            Instant now = clock.instant();
            Instant asyncCutoff = now.minus(ASYNC_COOLDOWN);
            Instant staleCutoff = now.minus(STALE_RESERVATION_THRESHOLD);

            sampleOne("timeout_verify", () -> orderRepository.countExpiredPendingOrders(now));
            sampleOne("payment_create", () -> orderRepository.countPendingPaymentCreateForCompensate(asyncCutoff));
            sampleOne("channel_deduct", () -> orderRepository.countPendingChannelDeductForCompensate(asyncCutoff));
            sampleOne("redis_sync", () -> orderRepository.countUnsyncedCanceledForCompensate(asyncCutoff));
            sampleOne("refund", () -> refundRepository.countRefundingDue(now));
            sampleOne("reservation_stale", () -> quotaReservationPort.findStaleReservations(staleCutoff).size());
        });
    }

    private void sampleOne(String queue, LongSupplier counter) {
        try {
            metricsPort.updateBacklogGauge(queue, counter.getAsLong());
        } catch (RuntimeException ex) {
            log.warn("event=backlog_sample_failed queue={}", queue, ex);
        }
    }
}
