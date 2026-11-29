package com.xfwang1993.seckill;

import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.infrastructure.rpc.GrpcAuthAdapter;
import com.xfwang1993.seckill.infrastructure.rpc.GrpcInventoryAdapter;
import com.xfwang1993.seckill.infrastructure.rpc.GrpcPaymentAdapter;
import com.xfwang1993.seckill.integrations.NacosEndpointResolver;
import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import jakarta.annotation.PreDestroy;
import org.slf4j.MDC;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

@Configuration(proxyBeanMethods = false)
@Profile("integrations")
@EnableConfigurationProperties(GrpcChannelConfiguration.Settings.class)
class GrpcChannelConfiguration {
    @ConfigurationProperties("seckill.grpc")
    record Settings(Endpoint auth, Endpoint inventory, Endpoint payment, boolean tls) {}

    record Endpoint(String target, int channels, int bulkheadMaxConcurrent, long deadlineMillis,
                    long skuQueryDeadlineMillis, long deductDeadlineMillis, long ledgerDeadlineMillis,
                    long createDeadlineMillis, long queryDeadlineMillis, long refundDeadlineMillis,
                    long reconcileDeadlineMillis) {}

    private final Settings settings;
    private final ObjectProvider<NacosEndpointResolver> resolver;
    private final List<ManagedChannel> managed = new ArrayList<>();

    GrpcChannelConfiguration(Settings settings, ObjectProvider<NacosEndpointResolver> resolver) {
        this.settings = settings;
        this.resolver = resolver;
    }

    @Bean
    GrpcAuthAdapter auth(PurchaseMetricsPort metrics) {
        Endpoint endpoint = settings.auth();
        return new GrpcAuthAdapter(channels(endpoint), endpoint.deadlineMillis(),
                CircuitBreaker.ofDefaults("verifyCookie"), bulkhead("auth", endpoint), metrics);
    }

    @Bean
    GrpcInventoryAdapter inventory(PurchaseMetricsPort metrics) {
        Endpoint endpoint = settings.inventory();
        return new GrpcInventoryAdapter(channels(endpoint), endpoint.skuQueryDeadlineMillis(),
                endpoint.deductDeadlineMillis(), endpoint.ledgerDeadlineMillis(),
                CircuitBreaker.ofDefaults("skuQuery"), CircuitBreaker.ofDefaults("deductInventory"),
                bulkhead("inventory", endpoint), metrics);
    }

    @Bean
    GrpcPaymentAdapter payment(PurchaseMetricsPort metrics) {
        Endpoint endpoint = settings.payment();
        return new GrpcPaymentAdapter(channels(endpoint), endpoint.createDeadlineMillis(), endpoint.queryDeadlineMillis(),
                endpoint.refundDeadlineMillis(), endpoint.reconcileDeadlineMillis(), CircuitBreaker.ofDefaults("createPayment"),
                CircuitBreaker.ofDefaults("queryPayment"), CircuitBreaker.ofDefaults("refund"), bulkhead("payment", endpoint), metrics);
    }

    private List<ManagedChannel> channels(Endpoint endpoint) {
        if (endpoint.channels() <= 0) {
            throw new IllegalArgumentException("gRPC channel count must be positive");
        }
        List<ManagedChannel> pool = new ArrayList<>(endpoint.channels());
        for (int i = 0; i < endpoint.channels(); i++) {
            ManagedChannelBuilder<?> builder = ManagedChannelBuilder.forTarget(endpoint.target())
                    .disableRetry().intercept(new TraceInterceptor());
            if (endpoint.target().startsWith("nacos:///")) {
                builder.nameResolverFactory(resolver.getObject()).defaultLoadBalancingPolicy("round_robin");
            }
            if (!settings.tls()) {
                builder.usePlaintext();
            }
            ManagedChannel channel = builder.build();
            managed.add(channel);
            pool.add(channel);
        }
        return pool;
    }

    private static Bulkhead bulkhead(String name, Endpoint endpoint) {
        return Bulkhead.of(name, BulkheadConfig.custom().maxWaitDuration(Duration.ZERO)
                .maxConcurrentCalls(endpoint.bulkheadMaxConcurrent()).build());
    }

    @PreDestroy
    void close() throws InterruptedException {
        managed.forEach(ManagedChannel::shutdown);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        try {
            for (ManagedChannel channel : managed) {
                channel.awaitTermination(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            }
        } finally {
            managed.forEach(ManagedChannel::shutdownNow);
        }
    }

    private static final class TraceInterceptor implements ClientInterceptor {
        private static final Metadata.Key<String> TRACE_ID = Metadata.Key.of("x-trace-id", Metadata.ASCII_STRING_MARSHALLER);
        private static final Metadata.Key<String> SPAN_ID = Metadata.Key.of("x-span-id", Metadata.ASCII_STRING_MARSHALLER);

        @Override
        public <Q, S> ClientCall<Q, S> interceptCall(MethodDescriptor<Q, S> method, CallOptions options, Channel next) {
            return new ForwardingClientCall.SimpleForwardingClientCall<>(next.newCall(method, options)) {
                @Override
                public void start(Listener<S> listener, Metadata headers) {
                    if (MDC.get("traceId") != null) {
                        headers.put(TRACE_ID, MDC.get("traceId"));
                    }
                    if (MDC.get("spanId") != null) {
                        headers.put(SPAN_ID, MDC.get("spanId"));
                    }
                    super.start(listener, headers);
                }
            };
        }
    }
}
