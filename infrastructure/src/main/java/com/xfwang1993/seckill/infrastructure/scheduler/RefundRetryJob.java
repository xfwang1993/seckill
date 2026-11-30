package com.xfwang1993.seckill.infrastructure.scheduler;

import com.xfwang1993.seckill.application.order.ExecuteRefundUseCase;
import com.xfwang1993.seckill.infrastructure.observability.MdcBatchSupport;
import net.javacrumbs.shedlock.spring.annotation.SchedulerLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;

import java.util.Objects;

/**
 * Refund retry ShedLock job ({@code seckill_refund_retry}, every 10s, T059, FR-15.2).
 */
public class RefundRetryJob {

    private static final Logger log = LoggerFactory.getLogger(RefundRetryJob.class);

    private final ExecuteRefundUseCase executeRefundUseCase;

    public RefundRetryJob(ExecuteRefundUseCase executeRefundUseCase) {
        this.executeRefundUseCase = Objects.requireNonNull(executeRefundUseCase);
    }

    @Scheduled(fixedDelay = 10_000L)
    @SchedulerLock(name = "seckill_refund_retry", lockAtMostFor = "PT45S", lockAtLeastFor = "PT2S")
    public void run() {
        MdcBatchSupport.runInBatch("refund-retry", () -> {
            int processed = executeRefundUseCase.retryDueRefunds(200);
            if (processed > 0) {
                log.info("event=refund_retry_batch processed={}", processed);
            }
        });
    }
}
