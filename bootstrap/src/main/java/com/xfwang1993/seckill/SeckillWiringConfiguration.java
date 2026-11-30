package com.xfwang1993.seckill;

import com.xfwang1993.seckill.api.common.AuthInterceptor;
import com.xfwang1993.seckill.api.common.IngressOverloadFilter;
import com.xfwang1993.seckill.api.common.MdcTraceFilter;
import com.xfwang1993.seckill.api.common.OpsAuthInterceptor;
import com.xfwang1993.seckill.api.common.WebMvcAuthConfiguration;
import com.xfwang1993.seckill.application.campaign.CancelCampaignUseCase;
import com.xfwang1993.seckill.application.campaign.CreateCampaignUseCase;
import com.xfwang1993.seckill.application.campaign.QueryCampaignInventoryUseCase;
import com.xfwang1993.seckill.application.campaign.QueryCampaignUseCase;
import com.xfwang1993.seckill.application.campaign.UpdateCampaignUseCase;
import com.xfwang1993.seckill.application.order.CancelOrderUseCase;
import com.xfwang1993.seckill.application.order.DeductChannelInventoryUseCase;
import com.xfwang1993.seckill.application.order.ExecuteRefundUseCase;
import com.xfwang1993.seckill.application.order.GetOrCreatePaymentUseCase;
import com.xfwang1993.seckill.application.order.HandlePaymentNotificationUseCase;
import com.xfwang1993.seckill.application.order.QueryOrderUseCase;
import com.xfwang1993.seckill.application.order.VerifyTimeoutOrdersUseCase;
import com.xfwang1993.seckill.application.port.CampaignCachePort;
import com.xfwang1993.seckill.application.port.InventorySystemPort;
import com.xfwang1993.seckill.application.port.PaymentGatewayPort;
import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.application.port.QuotaReservationPort;
import com.xfwang1993.seckill.application.port.ReadRoutingPort;
import com.xfwang1993.seckill.application.port.TaskContextPropagator;
import com.xfwang1993.seckill.application.purchase.ProcessOrderCreationUseCase;
import com.xfwang1993.seckill.application.purchase.QueryPurchaseResultUseCase;
import com.xfwang1993.seckill.application.purchase.RecoverStaleReservationUseCase;
import com.xfwang1993.seckill.application.purchase.SubmitPurchaseUseCase;
import com.xfwang1993.seckill.application.reconciliation.CompensateOrderAsyncUseCase;
import com.xfwang1993.seckill.application.reconciliation.ReconcileExternalInventoryUseCase;
import com.xfwang1993.seckill.application.reconciliation.ReconcileInternalInventoryUseCase;
import com.xfwang1993.seckill.application.reconciliation.ReconcilePaymentUseCase;
import com.xfwang1993.seckill.domain.campaign.CampaignRepository;
import com.xfwang1993.seckill.domain.order.RefundRecordRepository;
import com.xfwang1993.seckill.domain.order.SeckillOrderRepository;
import com.xfwang1993.seckill.domain.purchase.SignedTicketCodec;
import com.xfwang1993.seckill.domain.shared.TsidGenerator;
import com.xfwang1993.seckill.infrastructure.cache.CaffeineLocalCacheAdapter;
import com.xfwang1993.seckill.infrastructure.observability.BacklogMetricsSampler;
import com.xfwang1993.seckill.infrastructure.observability.MdcBatchSupport;
import com.xfwang1993.seckill.infrastructure.observability.MicrometerPurchaseMetricsAdapter;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

import java.time.Clock;
import java.time.Duration;

@Configuration(proxyBeanMethods = false)
@Import({
        CancelCampaignUseCase.class,
        CreateCampaignUseCase.class,
        QueryCampaignInventoryUseCase.class,
        UpdateCampaignUseCase.class,
        CancelOrderUseCase.class,
        DeductChannelInventoryUseCase.class,
        ExecuteRefundUseCase.class,
        GetOrCreatePaymentUseCase.class,
        HandlePaymentNotificationUseCase.class,
        ProcessOrderCreationUseCase.class,
        QueryPurchaseResultUseCase.class,
        RecoverStaleReservationUseCase.class,
        SubmitPurchaseUseCase.class,
        CompensateOrderAsyncUseCase.class,
        ReconcileExternalInventoryUseCase.class,
        ReconcileInternalInventoryUseCase.class,
        ReconcilePaymentUseCase.class,
        AuthInterceptor.class,
        MdcTraceFilter.class,
        WebMvcAuthConfiguration.class,
        MicrometerPurchaseMetricsAdapter.class
})
class SeckillWiringConfiguration {
    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    TaskContextPropagator taskContextPropagator() {
        return MdcBatchSupport.propagator();
    }

    @Bean
    QueryCampaignUseCase queryCampaignUseCase(
            CampaignRepository campaignRepository,
            CampaignCachePort campaignCachePort,
            QuotaReservationPort quotaReservationPort,
            InventorySystemPort inventorySystemPort,
            ObjectProvider<ReadRoutingPort> readRoutingPort,
            Clock clock) {
        return new QueryCampaignUseCase(
                campaignRepository,
                campaignCachePort,
                quotaReservationPort,
                inventorySystemPort,
                readRoutingPort.getIfAvailable(() -> ReadRoutingPort.DIRECT),
                clock);
    }

    @Bean
    QueryOrderUseCase queryOrderUseCase(
            SeckillOrderRepository orderRepository,
            ObjectProvider<ReadRoutingPort> readRoutingPort) {
        return new QueryOrderUseCase(
                orderRepository,
                readRoutingPort.getIfAvailable(() -> ReadRoutingPort.DIRECT));
    }

    @Bean
    VerifyTimeoutOrdersUseCase verifyTimeoutOrdersUseCase(
            SeckillOrderRepository orderRepository,
            PaymentGatewayPort paymentGatewayPort,
            HandlePaymentNotificationUseCase paymentNotificationUseCase,
            CancelOrderUseCase cancelOrderUseCase,
            PurchaseMetricsPort metricsPort,
            TaskContextPropagator taskContextPropagator,
            Clock clock) {
        return new VerifyTimeoutOrdersUseCase(
                orderRepository,
                paymentGatewayPort,
                paymentNotificationUseCase,
                cancelOrderUseCase,
                metricsPort,
                taskContextPropagator,
                clock);
    }

    @Bean
    BacklogMetricsSampler backlogMetricsSampler(
            SeckillOrderRepository orderRepository,
            RefundRecordRepository refundRepository,
            QuotaReservationPort quotaReservationPort,
            PurchaseMetricsPort metricsPort,
            Clock clock) {
        return new BacklogMetricsSampler(orderRepository, refundRepository, quotaReservationPort, metricsPort, clock);
    }

    @Bean
    TsidGenerator idGenerator(@Value("${seckill.node-id}") long nodeId, Clock clock) {
        return new TsidGenerator(nodeId, clock);
    }

    @Bean
    SignedTicketCodec signedTicketCodec(@Value("${seckill.ticket.hmac-secret}") String secret) {
        return new SignedTicketCodec(secret);
    }

    @Bean
    OpsAuthInterceptor opsAuthInterceptor(@Value("${seckill.ops.auth-token}") String token) {
        return new OpsAuthInterceptor(token);
    }

    @Bean
    CaffeineLocalCacheAdapter campaignCache(
            @Value("${seckill.cache.campaign-max-size}") long campaignCapacity,
            @Value("${seckill.cache.campaign-locked-ttl-minutes}") long campaignMinutes,
            @Value("${seckill.cache.stock-indicator-max-size}") long stockCapacity,
            @Value("${seckill.cache.stock-indicator-ttl-millis}") long stockMillis,
            @Value("${seckill.cache.sku-info-max-size}") long skuCapacity,
            @Value("${seckill.cache.sku-info-ttl-minutes}") long skuMinutes) {
        return new CaffeineLocalCacheAdapter(campaignCapacity, Duration.ofMinutes(campaignMinutes),
                stockCapacity, Duration.ofMillis(stockMillis), skuCapacity, Duration.ofMinutes(skuMinutes));
    }

    @Bean
    IngressOverloadFilter ingressOverloadFilter(
            @Value("${seckill.overload.enabled}") boolean enabled,
            @Value("${seckill.overload.max-qps-per-node}") int maxQps,
            @Value("${seckill.overload.burst-capacity}") int burst,
            @Value("${seckill.overload.max-submit-concurrency}") int submitLimit,
            @Value("${seckill.overload.max-total-concurrency}") int totalLimit,
            PurchaseMetricsPort metrics) {
        return new IngressOverloadFilter(enabled, maxQps, burst, submitLimit, totalLimit, metrics);
    }
}
