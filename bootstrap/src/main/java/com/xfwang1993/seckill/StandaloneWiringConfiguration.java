package com.xfwang1993.seckill;

import com.xfwang1993.seckill.application.order.CancelOrderUseCase;
import com.xfwang1993.seckill.application.order.DeductChannelInventoryUseCase;
import com.xfwang1993.seckill.application.order.ExecuteRefundUseCase;
import com.xfwang1993.seckill.application.order.GetOrCreatePaymentUseCase;
import com.xfwang1993.seckill.application.order.VerifyTimeoutOrdersUseCase;
import com.xfwang1993.seckill.application.purchase.ProcessOrderCreationUseCase;
import com.xfwang1993.seckill.application.purchase.RecoverStaleReservationUseCase;
import com.xfwang1993.seckill.application.reconciliation.CompensateOrderAsyncUseCase;
import com.xfwang1993.seckill.infrastructure.observability.BacklogMetricsSampler;
import com.xfwang1993.seckill.infrastructure.observability.MdcBatchSupport;
import com.xfwang1993.seckill.infrastructure.standalone.StandaloneAuditEventRepository;
import com.xfwang1993.seckill.infrastructure.standalone.StandaloneAuthAdapter;
import com.xfwang1993.seckill.infrastructure.standalone.StandaloneCampaignRepository;
import com.xfwang1993.seckill.infrastructure.standalone.StandaloneInventoryAdapter;
import com.xfwang1993.seckill.infrastructure.standalone.StandaloneLockAdapter;
import com.xfwang1993.seckill.infrastructure.standalone.StandaloneOrderAndQuotaAdapter;
import com.xfwang1993.seckill.infrastructure.standalone.StandalonePaymentAdapter;
import com.xfwang1993.seckill.infrastructure.standalone.StandaloneReconciliationRepository;
import com.xfwang1993.seckill.infrastructure.standalone.StandaloneRefundRecordRepository;
import com.xfwang1993.seckill.infrastructure.standalone.StandaloneTransactionAdapter;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

@Configuration(proxyBeanMethods = false)
@Profile("!integrations")
@Import({
        StandaloneAuditEventRepository.class,
        StandaloneAuthAdapter.class,
        StandaloneCampaignRepository.class,
        StandaloneInventoryAdapter.class,
        StandaloneLockAdapter.class,
        StandaloneOrderAndQuotaAdapter.class,
        StandalonePaymentAdapter.class,
        StandaloneReconciliationRepository.class,
        StandaloneRefundRecordRepository.class,
        StandaloneTransactionAdapter.class
})
class StandaloneWiringConfiguration {
    @Bean
    SmartInitializingSingleton localConsumers(
            StandaloneOrderAndQuotaAdapter queue, ProcessOrderCreationUseCase create,
            GetOrCreatePaymentUseCase payment, DeductChannelInventoryUseCase deduct, CancelOrderUseCase cancel) {
        return () -> {
            queue.setOrderCreateHandler(create::execute);
            queue.setPaymentCreateHandler(payment::compensateAsync);
            queue.setChannelDeductHandler(deduct::executeForOrder);
            queue.setRedisSyncHandler(cancel::syncCanceledOrderToRedis);
        };
    }

    /** A local broker has no delayed delivery. Poll the same durable business-state flags locally with batch MDC (T114, T122). */
    @Configuration(proxyBeanMethods = false)
    @Profile("!integrations")
    @ConditionalOnProperty(name = "seckill.scheduler.enabled", havingValue = "true")
    @EnableScheduling
    record LocalJobs(VerifyTimeoutOrdersUseCase timeout, CompensateOrderAsyncUseCase compensate,
                     RecoverStaleReservationUseCase recover, ExecuteRefundUseCase refund,
                     BacklogMetricsSampler backlogSampler) {
        @Scheduled(fixedDelay = 5_000)
        void verifyTimeouts() {
            MdcBatchSupport.runInBatch("timeout-verify", timeout::execute);
        }

        @Scheduled(fixedDelay = 15_000)
        void processOutstandingOrders() {
            MdcBatchSupport.runInBatch("order-compensate", () -> compensate.execute(false));
        }

        @Scheduled(fixedDelay = 2_000)
        void recoverReservations() {
            MdcBatchSupport.runInBatch("resv-recovery", recover::execute);
        }

        @Scheduled(fixedDelay = 10_000)
        void retryRefunds() {
            MdcBatchSupport.runInBatch("refund-retry", () -> refund.retryDueRefunds(200));
        }

        @Scheduled(fixedDelay = 5_000)
        void sampleBacklogMetrics() {
            backlogSampler.sampleNow();
        }
    }
}
