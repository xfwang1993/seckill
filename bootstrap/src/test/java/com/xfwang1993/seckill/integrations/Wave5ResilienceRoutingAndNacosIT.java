package com.xfwang1993.seckill.integrations;

import com.xfwang1993.seckill.IntegrationsWiringConfiguration;
import com.xfwang1993.seckill.api.common.IngressOverloadFilter;
import com.xfwang1993.seckill.application.campaign.QueryCampaignUseCase;
import com.xfwang1993.seckill.application.order.QueryOrderUseCase;
import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.application.purchase.ProcessOrderCreationUseCase;
import com.xfwang1993.seckill.domain.campaign.CampaignRepository;
import com.xfwang1993.seckill.domain.order.SeckillOrder;
import com.xfwang1993.seckill.domain.order.SeckillOrderRepository;
import com.xfwang1993.seckill.domain.shared.DomainException;
import com.xfwang1993.seckill.domain.shared.Money;
import com.xfwang1993.seckill.infrastructure.cache.CaffeineLocalCacheAdapter;
import com.xfwang1993.seckill.infrastructure.mq.OrderCreateConsumer;
import com.xfwang1993.seckill.infrastructure.persistence.ReadReplicaRoutingDataSource;
import com.xfwang1993.seckill.infrastructure.rpc.GrpcAuthAdapter;
import com.xfwang1993.seckill.infrastructure.rpc.GrpcInventoryAdapter;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.QueryChannelDeductionLedgerRequest;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.QueryChannelDeductionLedgerResponse;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.VerifyCookieRequest;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.VerifyCookieResponse;
import com.xfwang1993.seckill.infrastructure.standalone.StandaloneInventoryAdapter;
import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.grpc.CallOptions;
import io.grpc.ClientCall;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.lettuce.core.resource.ClientResources;
import io.lettuce.core.resource.DefaultClientResources;
import org.apache.rocketmq.client.apis.consumer.ConsumeResult;
import org.apache.rocketmq.client.apis.message.MessageView;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.ClassPathResource;

import javax.sql.DataSource;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.*;

/**
 * Docker-free, zero-socket integrations verification suite for Wave 5 (T116, T117, T123, T135).
 */
class Wave5ResilienceRoutingAndNacosIT {

    @Test
    void t116_authOverloadRetrySuppressionCircuitBreaker5sAndReconcileLoopGuard() {
        AtomicInteger authCalls = new AtomicInteger(0);
        AtomicInteger ledgerPages = new AtomicInteger(0);

        ManagedChannel authChannel = stubChannel(req -> {
            VerifyCookieRequest r = (VerifyCookieRequest) req;
            int n = authCalls.incrementAndGet();
            if ("transient-ok".equals(r.getCookieHeader()) && n == 1) {
                throw Status.UNAVAILABLE.withDescription("transient").asRuntimeException();
            }
            if ("always-fail".equals(r.getCookieHeader())) {
                throw Status.UNAVAILABLE.withDescription("down").asRuntimeException();
            }
            return VerifyCookieResponse.newBuilder().setValid(true).setUserId("u-1").build();
        });

        ManagedChannel invChannel = stubChannel(req -> {
            QueryChannelDeductionLedgerRequest r = (QueryChannelDeductionLedgerRequest) req;
            assertThat(r.getCampaignId()).isEqualTo("1");
            ledgerPages.incrementAndGet();
            // Repeating nextPageToken must break loop cleanly instead of spinning forever!
            return QueryChannelDeductionLedgerResponse.newBuilder().setNextPageToken("stuck-token").build();
        });

        PurchaseMetricsPort metrics = mock(PurchaseMetricsPort.class);
        AtomicBoolean overloaded = new AtomicBoolean(false);
        CircuitBreaker authCb = CircuitBreaker.of("verifyCookie", CircuitBreakerConfig.custom()
                .failureRateThreshold(50f).slidingWindowSize(4).minimumNumberOfCalls(4)
                .waitDurationInOpenState(Duration.ofSeconds(5)).permittedNumberOfCallsInHalfOpenState(2)
                .automaticTransitionFromOpenToHalfOpenEnabled(true).build());
        Bulkhead authBh = Bulkhead.of("auth", BulkheadConfig.custom()
                .maxWaitDuration(Duration.ZERO).maxConcurrentCalls(50).build());

        GrpcAuthAdapter auth = new GrpcAuthAdapter(List.of(authChannel), 500, authCb, authBh, metrics, overloaded::get);

        // 1) Normal mode: transient UNAVAILABLE retries once with jitter and succeeds!
        assertThat(auth.verifyCookie("transient-ok").valid()).isTrue();
        assertThat(authCalls.get()).isEqualTo(2);

        // 2) Overloaded mode: retry is suppressed (1 RPC per call). With 1 prior success in the size-4 window,
        //    3 failures reach 75% >= 50% failure rate and OPEN the CB before the 4th call!
        overloaded.set(true);
        authCalls.set(0);
        for (int i = 0; i < 4; i++) {
            assertThrows(DomainException.class, () -> auth.verifyCookie("always-fail"));
        }
        assertThat(authCalls.get()).isEqualTo(3);
        assertThat(authCb.getState()).isEqualTo(CircuitBreaker.State.OPEN);
        // Open circuit fast-fails without touching RPC channel.
        assertThrows(DomainException.class, () -> auth.verifyCookie("always-fail"));
        assertThat(authCalls.get()).isEqualTo(3);

        // 3) Reconcile ledger RPC uses dedicated bulkhead/CB and breaks on repeating page token!
        GrpcInventoryAdapter inv = new GrpcInventoryAdapter(
                List.of(invChannel), 150, 1000, 1000,
                CircuitBreaker.ofDefaults("sku"), CircuitBreaker.ofDefaults("deduct"),
                Bulkhead.ofDefaults("inv"), metrics);
        assertThat(inv.queryChannelDeductionLedger(1L, "sku-1", Instant.EPOCH, Instant.now())).isEmpty();
        assertThat(ledgerPages.get()).isEqualTo(2); // Page 1 ("") + Page 2 ("stuck-token"), then cycle guard stops!
    }

    @Test
    void t116_t117_readReplicaRoutingAndNacosDynamicConfigSwitchOnOffAndRecover() throws Exception {
        DataSource primary = mock(DataSource.class);
        DataSource replica = mock(DataSource.class);
        Connection primaryConn = mock(Connection.class);
        Connection replicaConn = mock(Connection.class);
        when(primary.getConnection()).thenReturn(primaryConn);
        when(replica.getConnection()).thenReturn(replicaConn);

        ReadReplicaRoutingDataSource routingDs = new ReadReplicaRoutingDataSource(primary, replica, false);
        AtomicReference<Connection> observedConn = new AtomicReference<>();

        CampaignRepository campaignRepo = mock(CampaignRepository.class);
        when(campaignRepo.findVisibleSummariesForCend(any())).thenAnswer(inv -> {
            observedConn.set(routingDs.getConnection());
            return List.of();
        });
        SeckillOrderRepository orderRepo = mock(SeckillOrderRepository.class);
        when(orderRepo.findById(anyLong())).thenAnswer(inv -> {
            observedConn.set(routingDs.getConnection());
            return Optional.of(SeckillOrder.createPending(
                    1L, 2L, "u1", 10L, "sku-1", Money.parse("10.00", "price"), Instant.parse("2026-11-30T10:00:00Z")));
        });

        Clock clock = Clock.fixed(Instant.parse("2026-11-30T10:00:00Z"), ZoneOffset.UTC);
        QueryCampaignUseCase queryCampaign = new QueryCampaignUseCase(
                campaignRepo, new CaffeineLocalCacheAdapter(), mock(), new StandaloneInventoryAdapter(), routingDs, clock);
        QueryOrderUseCase queryOrder = new QueryOrderUseCase(orderRepo, routingDs);

        // Fallback OFF -> eligible reads stay on primary.
        queryCampaign.listVisibleCampaigns();
        assertThat(observedConn.get()).isSameAs(primaryConn);
        queryOrder.getOrderDetail("u1", 1L);
        assertThat(observedConn.get()).isSameAs(primaryConn);

        // Nacos dynamic YAML toggles read-replica fallback ON + updates ingress/backpressure/CB cleanly!
        IngressOverloadFilter ingress = new IngressOverloadFilter(true, 5200, 1000, 600, 1500, null);
        PurchaseBackpressure backpressure = new PurchaseBackpressure(primary, ingress, clock);
        CircuitBreaker redisCb = CircuitBreaker.ofDefaults("redis");
        NacosConfiguration.applyDynamicConfig("""
                seckill:
                  overload:
                    max-qps-per-node: 6000
                    burst-capacity: 1200
                  backpressure:
                    tolerance-millis: 3000
                    stale-reservation-threshold: 5
                  datasource:
                    read-replica:
                      fallback-enabled: true
                  redis:
                    circuit-breaker:
                      forced-state: OPEN
                """, ingress, backpressure, routingDs, redisCb, null, null, null);

        assertThat(routingDs.isReadReplicaFallbackEnabled()).isTrue();
        assertThat(redisCb.getState()).isEqualTo(CircuitBreaker.State.FORCED_OPEN);

        // Fallback ON -> eligible C-end reads route to replica, while unscoped calls (writes/timeout/ops) stay on primary!
        queryCampaign.listVisibleCampaigns();
        assertThat(observedConn.get()).isSameAs(replicaConn);
        queryOrder.getOrderDetail("u1", 1L);
        assertThat(observedConn.get()).isSameAs(replicaConn);
        assertThat(routingDs.getConnection()).isSameAs(primaryConn);

        // Recovery via Nacos -> fallback OFF + CB CLOSED immediately returns all reads to primary!
        NacosConfiguration.applyDynamicConfig("""
                seckill:
                  datasource:
                    read-replica:
                      fallback-enabled: false
                  redis:
                    circuit-breaker:
                      forced-state: CLOSED
                """, ingress, backpressure, routingDs, redisCb, null, null, null);

        assertThat(routingDs.isReadReplicaFallbackEnabled()).isFalse();
        assertThat(redisCb.getState()).isEqualTo(CircuitBreaker.State.CLOSED);
        queryCampaign.listVisibleCampaigns();
        assertThat(observedConn.get()).isSameAs(primaryConn);
    }

    @Test
    void t123_t135_lettuce4IoThreadsHeapDumpFlagsDlqAlertAndIsolatedManagementPort() throws Exception {
        // T123: Lettuce customizer binds 4 I/O threads.
        var customizer = new IntegrationsWiringConfiguration().lettuceIoThreadsCustomizer(4);
        DefaultClientResources.Builder builder = DefaultClientResources.builder();
        customizer.customize(builder);
        ClientResources resources = builder.build();
        try {
            assertThat(resources.ioThreadPoolSize()).isEqualTo(4);
        } finally {
            resources.shutdown().get();
        }

        // T123: start-8c16g.sh includes OOM heap dump flags.
        String startScript = new ClassPathResource("ops/start-8c16g.sh").getContentAsString(StandardCharsets.UTF_8);
        assertThat(startScript).contains("-XX:+HeapDumpOnOutOfMemoryError").contains("-XX:HeapDumpPath=");

        // T114 / T135: prometheus-alerts.yml excludes 503 from 5xx alert and covers GC P99 & load-test 5xx.
        String alerts = new ClassPathResource("ops/prometheus-alerts.yml").getContentAsString(StandardCharsets.UTF_8);
        assertThat(alerts).contains("500|502|504").contains("SeckillGcPauseP99High").contains("SeckillLoadTestSystemErrors");

        // T135: application-integrations.yml isolates management.server.port.
        String intYml = new ClassPathResource("application-integrations.yml").getContentAsString(StandardCharsets.UTF_8);
        assertThat(intYml).contains("management:").contains("SECKILL_MANAGEMENT_PORT:8081");

        // T135: OrderCreateConsumer emits P0 DLQ metric when attempt >= 16 fails.
        ProcessOrderCreationUseCase uc = mock(ProcessOrderCreationUseCase.class);
        PurchaseMetricsPort metrics = mock(PurchaseMetricsPort.class);
        OrderCreateConsumer consumer = new OrderCreateConsumer(uc, metrics);
        MessageView badMsg = mock(MessageView.class);
        when(badMsg.getBody()).thenReturn(ByteBuffer.wrap("invalid".getBytes(StandardCharsets.UTF_8)));
        when(badMsg.getProperties()).thenReturn(Map.of("schemaVersion", "1"));
        when(badMsg.getDeliveryAttempt()).thenReturn(16);

        assertThat(consumer.consume(badMsg)).isEqualTo(ConsumeResult.FAILURE);
        verify(metrics).recordReconciliationDiff("internal", "ORDER_CREATE_DLQ", "P0");
    }

    private static ManagedChannel stubChannel(Function<Object, Object> handler) {
        return new ManagedChannel() {
            @Override public ManagedChannel shutdown() { return this; }
            @Override public boolean isShutdown() { return false; }
            @Override public boolean isTerminated() { return false; }
            @Override public ManagedChannel shutdownNow() { return this; }
            @Override public boolean awaitTermination(long timeout, TimeUnit unit) { return true; }
            @Override public String authority() { return "stub"; }

            @Override
            @SuppressWarnings("unchecked")
            public <ReqT, RespT> ClientCall<ReqT, RespT> newCall(
                    MethodDescriptor<ReqT, RespT> methodDescriptor, CallOptions callOptions) {
                return new ClientCall<>() {
                    private Listener<RespT> listener;
                    @Override public void start(Listener<RespT> responseListener, Metadata headers) {
                        this.listener = responseListener;
                    }
                    @Override public void request(int numMessages) {}
                    @Override public void cancel(String message, Throwable cause) {}
                    @Override public void halfClose() {}
                    @Override public void sendMessage(ReqT message) {
                        try {
                            RespT resp = (RespT) handler.apply(message);
                            listener.onHeaders(new Metadata());
                            listener.onMessage(resp);
                            listener.onClose(Status.OK, new Metadata());
                        } catch (StatusRuntimeException sre) {
                            listener.onClose(sre.getStatus(), new Metadata());
                        }
                    }
                };
            }
        };
    }
}
