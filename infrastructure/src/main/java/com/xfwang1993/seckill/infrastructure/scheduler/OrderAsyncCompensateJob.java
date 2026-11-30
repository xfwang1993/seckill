package com.xfwang1993.seckill.infrastructure.scheduler;

import com.xfwang1993.seckill.application.reconciliation.CompensateOrderAsyncUseCase;
import com.xfwang1993.seckill.infrastructure.observability.MdcBatchSupport;
import net.javacrumbs.shedlock.spring.annotation.SchedulerLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;

import java.util.Objects;

/**
 * Unified sparse-index async compensation ShedLock job ({@code seckill_order_async_compensate}, every 15s, T081, F6).
 * Seals all 4 RocketMQ self-produce/self-consume gaps and degrades to direct RPC/Redis execution when MQ is down.
 */
public class OrderAsyncCompensateJob {

    private static final Logger log = LoggerFactory.getLogger(OrderAsyncCompensateJob.class);

    private final CompensateOrderAsyncUseCase useCase;

    public OrderAsyncCompensateJob(CompensateOrderAsyncUseCase useCase) {
        this.useCase = Objects.requireNonNull(useCase);
    }

    @Scheduled(fixedDelay = 15_000L)
    @SchedulerLock(name = "seckill_order_async_compensate", lockAtMostFor = "PT45S", lockAtLeastFor = "PT3S")
    public void run() {
        MdcBatchSupport.runInBatch("order-compensate", () -> {
            CompensateOrderAsyncUseCase.CompensationSummary summary = useCase.execute(true);
            if (summary.paymentCompensated() + summary.channelDeductCompensated() + summary.redisSyncCompensated() > 0) {
                log.info("event=order_async_compensate payment={} channelDeduct={} redisSync={}",
                        summary.paymentCompensated(), summary.channelDeductCompensated(), summary.redisSyncCompensated());
            }
        });
    }
}
