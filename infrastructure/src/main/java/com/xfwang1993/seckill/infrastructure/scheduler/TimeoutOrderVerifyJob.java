package com.xfwang1993.seckill.infrastructure.scheduler;

import com.xfwang1993.seckill.application.order.VerifyTimeoutOrdersUseCase;
import com.xfwang1993.seckill.infrastructure.observability.MdcBatchSupport;
import net.javacrumbs.shedlock.spring.annotation.SchedulerLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;

import java.util.Objects;

/**
 * Expired order verification & timeout cancel ShedLock job ({@code seckill_timeout_verify}, every 5s, T065, FR-11.1).
 */
public class TimeoutOrderVerifyJob {

    private static final Logger log = LoggerFactory.getLogger(TimeoutOrderVerifyJob.class);

    private final VerifyTimeoutOrdersUseCase useCase;

    public TimeoutOrderVerifyJob(VerifyTimeoutOrdersUseCase useCase) {
        this.useCase = Objects.requireNonNull(useCase);
    }

    @Scheduled(fixedDelay = 5_000L)
    @SchedulerLock(name = "seckill_timeout_verify", lockAtMostFor = "PT45S", lockAtLeastFor = "PT2S")
    public void run() {
        MdcBatchSupport.runInBatch("timeout-verify", () -> {
            VerifyTimeoutOrdersUseCase.ScanSummary summary = useCase.execute();
            if (summary.scanned() > 0) {
                log.info("event=timeout_verify_batch scanned={} promotedPaid={} canceledTimeout={} deferred={}",
                        summary.scanned(), summary.promotedPaid(), summary.canceledTimeout(), summary.deferredOnError());
            }
        });
    }
}
