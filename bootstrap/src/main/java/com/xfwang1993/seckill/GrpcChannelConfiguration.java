package com.xfwang1993.seckill;

import com.xfwang1993.seckill.api.common.IngressOverloadFilter;
import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.infrastructure.rpc.GrpcAuthAdapter;
import com.xfwang1993.seckill.infrastructure.rpc.GrpcInventoryAdapter;
import com.xfwang1993.seckill.infrastructure.rpc.GrpcPaymentAdapter;
import com.xfwang1993.seckill.integrations.NacosEndpointResolver;
import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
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

    static final long DEFAULT_KEEPALIVE_SECONDS = 30L;
    static final long DEFAULT_KEEPALIVE_TIMEOUT_SECONDS = 10L;

    @ConfigurationProperties("seckill.grpc")
    record Settings(Endpoint auth, Endpoint inventory, Endpoint payment, boolean tls, Long keepAliveSeconds) {
        long effectiveKeepAliveSeconds() {
            return keepAliveSeconds != null && keepAliveSeconds > 0 ? keepAliveSeconds : DEFAULT_KEEPALIVE_SECONDS;
        }
    }

    record CircuitBreakerProps(
            Float failureRateThreshold,
            Integer slidingWindowSize,
            Integer minimumNumberOfCalls,
            Long waitOpenSeconds,
            Integer halfOpenCalls) {
        CircuitBreakerConfig toConfig(float defFailureRate, int defWindow, int defMinCalls, long defWaitOpenSec, int defHalfOpen) {
            return CircuitBreakerConfig.custom()
                    .failureRateThreshold(failureRateThreshold != null && failureRateThreshold > 0 ? failureRateThreshold : defFailureRate)
                    .slidingWindowSize(slidingWindowSize != null && slidingWindowSize > 0 ? slidingWindowSize : defWindow)
                    .minimumNumberOfCalls(minimumNumberOfCalls != null && minimumNumberOfCalls > 0 ? minimumNumberOfCalls : defMinCalls)
                    .waitDurationInOpenState(Duration.ofSeconds(waitOpenSeconds != null && waitOpenSeconds > 0 ? waitOpenSeconds : defWaitOpenSec))
                    .permittedNumberOfCallsInHalfOpenState(halfOpenCalls != null && halfOpenCalls > 0 ? halfOpenCalls : defHalfOpen)
                    .automaticTransitionFromOpenToHalfOpenEnabled(true)
                    .build();
        }
    }

    record Endpoint(String target, int channels, int bulkheadMaxConcurrent, Integer reconcileBulkheadMaxConcurrent,
                    long deadlineMillis,
                    long skuQueryDeadlineMillis, long deductDeadlineMillis, long ledgerDeadlineMillis,
                    long createDeadlineMillis, long queryDeadlineMillis, long refundDeadlineMillis,
                    long reconcileDeadlineMillis,
                    CircuitBreakerProps circuitBreaker) {
        int effectiveReconcileBulkhead() {
            return reconcileBulkheadMaxConcurrent != null && reconcileBulkheadMaxConcurrent > 0
                    ? reconcileBulkheadMaxConcurrent : 4;
        }
    }

    private final Settings settings;
    private final ObjectProvider<NacosEndpointResolver> resolver;
    private final List<ManagedChannel> managed = new ArrayList<>();

    GrpcChannelConfiguration(Settings settings, ObjectProvider<NacosEndpointResolver> resolver) {
        this.settings = settings;
        this.resolver = resolver;
    }

    @Bean
    GrpcAuthAdapter auth(PurchaseMetricsPort metrics, ObjectProvider<IngressOverloadFilter> ingressOverloadFilter) {
        Endpoint endpoint = settings.auth();
        // T116: Auth CB 50% failure rate, 5s open, 5 half-open probes + overload retry suppression.
        CircuitBreaker cb = buildCircuitBreaker("verifyCookie", endpoint.circuitBreaker(), 50f, 20, 10, 5L, 5);
        IngressOverloadFilter filter = ingressOverloadFilter.getIfAvailable();
        return new GrpcAuthAdapter(channels(endpoint), endpoint.deadlineMillis(),
                cb, bulkhead("auth", endpoint.bulkheadMaxConcurrent()), metrics,
                filter == null ? () -> false : filter::isOverloaded);
    }

    @Bean
    GrpcInventoryAdapter inventory(PurchaseMetricsPort metrics) {
        Endpoint endpoint = settings.inventory();
        CircuitBreaker skuCb = buildCircuitBreaker("skuQuery", endpoint.circuitBreaker(), 50f, 20, 10, 10L, 5);
        CircuitBreaker deductCb = buildCircuitBreaker("deductInventory", endpoint.circuitBreaker(), 50f, 20, 10, 10L, 5);
        CircuitBreaker reconcileCb = buildCircuitBreaker("inventoryReconcile", endpoint.circuitBreaker(), 50f, 10, 5, 10L, 3);
        return new GrpcInventoryAdapter(channels(endpoint), endpoint.skuQueryDeadlineMillis(),
                endpoint.deductDeadlineMillis(), endpoint.ledgerDeadlineMillis(),
                skuCb, deductCb, reconcileCb,
                bulkhead("inventory", endpoint.bulkheadMaxConcurrent()),
                bulkhead("inventoryReconcile", endpoint.effectiveReconcileBulkhead()),
                metrics);
    }

    @Bean
    GrpcPaymentAdapter payment(PurchaseMetricsPort metrics) {
        Endpoint endpoint = settings.payment();
        CircuitBreaker createCb = buildCircuitBreaker("createPayment", endpoint.circuitBreaker(), 50f, 20, 10, 10L, 5);
        CircuitBreaker queryCb = buildCircuitBreaker("queryPayment", endpoint.circuitBreaker(), 50f, 20, 10, 10L, 5);
        CircuitBreaker refundCb = buildCircuitBreaker("refund", endpoint.circuitBreaker(), 50f, 20, 10, 10L, 5);
        CircuitBreaker reconcileCb = buildCircuitBreaker("paymentReconcile", endpoint.circuitBreaker(), 50f, 10, 5, 10L, 3);
        return new GrpcPaymentAdapter(channels(endpoint), endpoint.createDeadlineMillis(), endpoint.queryDeadlineMillis(),
                endpoint.refundDeadlineMillis(), endpoint.reconcileDeadlineMillis(),
                createCb, queryCb, refundCb, reconcileCb,
                bulkhead("payment", endpoint.bulkheadMaxConcurrent()),
                bulkhead("paymentReconcile", endpoint.effectiveReconcileBulkhead()),
                metrics);
    }

    static CircuitBreaker buildCircuitBreaker(
            String name, CircuitBreakerProps props,
            float defFailureRate, int defWindow, int defMinCalls, long defWaitOpenSec, int defHalfOpen) {
        CircuitBreakerConfig cfg = props != null
                ? props.toConfig(defFailureRate, defWindow, defMinCalls, defWaitOpenSec, defHalfOpen)
                : CircuitBreakerConfig.custom()
                        .failureRateThreshold(defFailureRate)
                        .slidingWindowSize(defWindow)
                        .minimumNumberOfCalls(defMinCalls)
                        .waitDurationInOpenState(Duration.ofSeconds(defWaitOpenSec))
                        .permittedNumberOfCallsInHalfOpenState(defHalfOpen)
                        .automaticTransitionFromOpenToHalfOpenEnabled(true)
                        .build();
        return CircuitBreaker.of(name, cfg);
    }

    private List<ManagedChannel> channels(Endpoint endpoint) {
        if (endpoint.channels() <= 0) {
            throw new IllegalArgumentException("gRPC channel count must be positive");
        }
        long keepAliveSec = settings.effectiveKeepAliveSeconds();
        List<ManagedChannel> pool = new ArrayList<>(endpoint.channels());
        for (int i = 0; i < endpoint.channels(); i++) {
            ManagedChannelBuilder<?> builder = ManagedChannelBuilder.forTarget(endpoint.target())
                    .disableRetry()
                    .keepAliveTime(keepAliveSec, TimeUnit.SECONDS)
                    .keepAliveTimeout(DEFAULT_KEEPALIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .keepAliveWithoutCalls(true)
                    .intercept(new TraceInterceptor());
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

    private static Bulkhead bulkhead(String name, int maxConcurrent) {
        return Bulkhead.of(name, BulkheadConfig.custom().maxWaitDuration(Duration.ZERO)
                .maxConcurrentCalls(Math.max(1, maxConcurrent)).build());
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
