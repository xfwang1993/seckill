package com.xfwang1993.seckill.integrations;

import com.alibaba.nacos.api.NacosFactory;
import com.alibaba.nacos.api.PropertyKeyConst;
import com.alibaba.nacos.api.config.ConfigService;
import com.alibaba.nacos.api.config.listener.Listener;
import com.alibaba.nacos.api.exception.NacosException;
import com.alibaba.nacos.api.naming.NamingService;
import com.xfwang1993.seckill.api.common.IngressOverloadFilter;
import com.xfwang1993.seckill.infrastructure.persistence.ReadReplicaRoutingDataSource;
import com.xfwang1993.seckill.infrastructure.rpc.GrpcAuthAdapter;
import com.xfwang1993.seckill.infrastructure.rpc.GrpcInventoryAdapter;
import com.xfwang1993.seckill.infrastructure.rpc.GrpcPaymentAdapter;
import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.config.YamlPropertiesFactoryBean;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;
import org.springframework.context.annotation.Profile;
import org.springframework.core.io.ByteArrayResource;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Locale;
import java.util.Properties;
import java.util.concurrent.Executor;

/**
 * Nacos naming & dynamic configuration wiring supporting partial YAML updates for ingress token bucket,
 * backpressure thresholds, read-replica fallback toggle (T117), gRPC bulkheads, and circuit-breaker overrides (T116, T135).
 */
@Configuration(proxyBeanMethods = false)
@Profile("integrations")
@ConditionalOnProperty(name = "seckill.nacos.enabled", matchIfMissing = true)
@EnableConfigurationProperties(NacosConfiguration.Settings.class)
class NacosConfiguration {
    private static final Logger log = LoggerFactory.getLogger(NacosConfiguration.class);

    @ConfigurationProperties("seckill.nacos")
    record Settings(String serverAddr, String namespace, String dataId, String group, String username, String password) {
        Properties properties() {
            Properties properties = new Properties();
            properties.setProperty(PropertyKeyConst.SERVER_ADDR, serverAddr);
            properties.setProperty(PropertyKeyConst.NAMESPACE, namespace);
            properties.setProperty("namingLoadCacheAtStart", "true");
            if (username != null && password != null) {
                properties.setProperty(PropertyKeyConst.USERNAME, username);
                properties.setProperty(PropertyKeyConst.PASSWORD, password);
            }
            return properties;
        }
    }

    @Bean(destroyMethod = "shutDown")
    @Lazy
    NamingService namingService(Settings settings) throws NacosException {
        return NacosFactory.createNamingService(settings.properties());
    }

    @Bean
    @Lazy
    NacosEndpointResolver endpointResolver(NamingService naming, Settings settings) {
        return new NacosEndpointResolver(naming, settings.group());
    }

    @Bean(destroyMethod = "shutDown")
    ConfigService nacosConfigService(Settings settings) throws NacosException {
        return NacosFactory.createConfigService(settings.properties());
    }

    @Bean
    ApplicationRunner watchDynamicConfig(
            Settings settings,
            ConfigService client,
            IngressOverloadFilter filter,
            ObjectProvider<PurchaseBackpressure> backpressureProvider,
            ObjectProvider<ReadReplicaRoutingDataSource> readReplicaProvider,
            @Qualifier("redisCircuitBreaker") ObjectProvider<CircuitBreaker> redisCbProvider,
            ObjectProvider<GrpcAuthAdapter> authAdapterProvider,
            ObjectProvider<GrpcInventoryAdapter> inventoryAdapterProvider,
            ObjectProvider<GrpcPaymentAdapter> paymentAdapterProvider) {
        Listener listener = new Listener() {
            public Executor getExecutor() {
                return null; // Use Nacos' managed listener executor.
            }

            public void receiveConfigInfo(String text) {
                applyDynamicConfig(
                        text,
                        filter,
                        backpressureProvider.getIfAvailable(),
                        readReplicaProvider.getIfAvailable(),
                        redisCbProvider.getIfAvailable(),
                        authAdapterProvider.getIfAvailable(),
                        inventoryAdapterProvider.getIfAvailable(),
                        paymentAdapterProvider.getIfAvailable());
            }
        };
        return args -> {
            // Register the watch before loading the snapshot so a temporary outage still permits recovery.
            client.addListener(settings.dataId(), settings.group(), listener);
            try {
                listener.receiveConfigInfo(client.getConfig(settings.dataId(), settings.group(), 1000));
            } catch (NacosException ex) {
                log.warn("event=nacos_snapshot_unavailable errorCode={}", ex.getErrCode(), ex);
            }
        };
    }

    static void applyDynamicConfig(
            String text,
            IngressOverloadFilter filter,
            PurchaseBackpressure backpressure,
            ReadReplicaRoutingDataSource readReplica,
            CircuitBreaker redisCb,
            GrpcAuthAdapter authAdapter,
            GrpcInventoryAdapter inventoryAdapter,
            GrpcPaymentAdapter paymentAdapter) {
        if (text == null || text.isBlank()) {
            return;
        }
        try {
            YamlPropertiesFactoryBean parser = new YamlPropertiesFactoryBean();
            parser.setResources(new ByteArrayResource(text.getBytes(StandardCharsets.UTF_8)));
            Properties properties = parser.getObject();
            if (properties == null || properties.isEmpty()) {
                return;
            }

            // 1. Ingress token bucket limits (both required if either is present).
            String rawQps = properties.getProperty("seckill.overload.max-qps-per-node");
            String rawBurst = properties.getProperty("seckill.overload.burst-capacity");
            if (filter != null && rawQps != null && rawBurst != null) {
                int qps = Integer.parseInt(rawQps.trim());
                int burst = Integer.parseInt(rawBurst.trim());
                if (qps < 1 || burst < 1) {
                    throw new IllegalArgumentException("Ingress limits must be positive");
                }
                filter.updateLimits(qps, burst);
            }

            // 2. Backpressure probe thresholds (T105, T116).
            String rawTol = properties.getProperty("seckill.backpressure.tolerance-millis");
            String rawStale = properties.getProperty("seckill.backpressure.stale-reservation-threshold");
            if (backpressure != null && (rawTol != null || rawStale != null)) {
                long tolMs = rawTol != null ? Long.parseLong(rawTol.trim()) : 5000L;
                int staleCount = rawStale != null ? Integer.parseInt(rawStale.trim()) : 1;
                backpressure.updateThresholds(tolMs, staleCount);
            }

            // 3. Primary DB outage read-replica fallback switch (T117).
            String rawReplicaFallback = properties.getProperty("seckill.datasource.read-replica.fallback-enabled");
            if (readReplica != null && rawReplicaFallback != null) {
                readReplica.setReadReplicaFallbackEnabled(Boolean.parseBoolean(rawReplicaFallback.trim()));
            }

            // 4. gRPC Bulkhead dynamic concurrency updates (T116).
            updateBulkheadIfPresent(properties, "seckill.grpc.auth.bulkhead-max-concurrent",
                    authAdapter == null ? null : authAdapter.bulkhead());
            updateBulkheadIfPresent(properties, "seckill.grpc.inventory.bulkhead-max-concurrent",
                    inventoryAdapter == null ? null : inventoryAdapter.bulkhead());
            updateBulkheadIfPresent(properties, "seckill.grpc.inventory.reconcile-bulkhead-max-concurrent",
                    inventoryAdapter == null ? null : inventoryAdapter.reconcileBulkhead());
            updateBulkheadIfPresent(properties, "seckill.grpc.payment.bulkhead-max-concurrent",
                    paymentAdapter == null ? null : paymentAdapter.bulkhead());
            updateBulkheadIfPresent(properties, "seckill.grpc.payment.reconcile-bulkhead-max-concurrent",
                    paymentAdapter == null ? null : paymentAdapter.reconcileBulkhead());

            // 5. Circuit breaker manual state override (OPEN / CLOSED / RESET) for incident drill/mitigation (T116).
            applyCircuitStateOverride(properties.getProperty("seckill.redis.circuit-breaker.forced-state"), redisCb);
            applyCircuitStateOverride(properties.getProperty("seckill.grpc.auth.circuit-breaker.forced-state"),
                    authAdapter == null ? null : authAdapter.circuitBreaker());
        } catch (RuntimeException ex) {
            log.warn("event=invalid_nacos_dynamic_config", ex);
        }
    }

    private static void updateBulkheadIfPresent(Properties properties, String key, Bulkhead bulkhead) {
        if (bulkhead == null) {
            return;
        }
        String raw = properties.getProperty(key);
        if (raw == null || raw.isBlank()) {
            return;
        }
        int maxConcurrent = Integer.parseInt(raw.trim());
        if (maxConcurrent < 1) {
            throw new IllegalArgumentException(key + " must be positive");
        }
        bulkhead.changeConfig(BulkheadConfig.custom()
                .maxWaitDuration(Duration.ZERO)
                .maxConcurrentCalls(maxConcurrent)
                .build());
    }

    private static void applyCircuitStateOverride(String rawState, CircuitBreaker cb) {
        if (cb == null || rawState == null || rawState.isBlank()) {
            return;
        }
        switch (rawState.trim().toUpperCase(Locale.ROOT)) {
            case "OPEN", "FORCED_OPEN" -> cb.transitionToForcedOpenState();
            case "CLOSED" -> cb.transitionToClosedState();
            case "RESET" -> cb.reset();
            default -> throw new IllegalArgumentException("Unsupported circuit breaker forced-state: " + rawState);
        }
    }
}
