package com.xfwang1993.seckill.infrastructure.scheduler;

import com.xfwang1993.seckill.application.purchase.RecoverStaleReservationUseCase;
import com.xfwang1993.seckill.infrastructure.observability.MdcBatchSupport;
import net.javacrumbs.shedlock.spring.annotation.SchedulerLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;

import java.util.Objects;

/**
 * Stale Redis reservation recovery ShedLock job ({@code seckill_reservation_recovery}, every 2s, T080, AC-5).
 */
public class ReservationRecoveryJob {

    private static final Logger log = LoggerFactory.getLogger(ReservationRecoveryJob.class);

    private final RecoverStaleReservationUseCase useCase;

    public ReservationRecoveryJob(RecoverStaleReservationUseCase useCase) {
        this.useCase = Objects.requireNonNull(useCase);
    }

    @Scheduled(fixedDelay = 2_000L)
    @SchedulerLock(name = "seckill_reservation_recovery", lockAtMostFor = "PT15S", lockAtLeastFor = "PT1S")
    public void run() {
        MdcBatchSupport.runInBatch("resv-recovery", () -> {
            int handled = useCase.execute();
            if (handled > 0) {
                log.info("event=reservation_recovery_completed handled={}", handled);
            }
        });
    }
}
