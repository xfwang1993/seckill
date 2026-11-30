package com.xfwang1993.seckill;

import com.alibaba.druid.pool.DruidDataSource;
import com.xfwang1993.seckill.application.port.DistributedLockPort;
import com.xfwang1993.seckill.infrastructure.cache.RedisLockConfiguration;
import com.xfwang1993.seckill.infrastructure.cache.RedisQuotaReservationAdapter;
import com.xfwang1993.seckill.infrastructure.cache.RedisTicketCacheAdapter;
import com.xfwang1993.seckill.infrastructure.cache.RedisUserRateLimitAdapter;
import com.xfwang1993.seckill.infrastructure.observability.BacklogMetricsSampler;
import com.xfwang1993.seckill.infrastructure.persistence.MybatisAuditEventRepository;
import com.xfwang1993.seckill.infrastructure.persistence.MybatisCampaignRepository;
import com.xfwang1993.seckill.infrastructure.persistence.MybatisReconciliationRepository;
import com.xfwang1993.seckill.infrastructure.persistence.MybatisRefundRecordRepository;
import com.xfwang1993.seckill.infrastructure.persistence.MybatisSeckillOrderRepository;
import com.xfwang1993.seckill.infrastructure.persistence.ReadReplicaRoutingDataSource;
import com.xfwang1993.seckill.infrastructure.persistence.SpringTransactionAdapter;
import com.xfwang1993.seckill.infrastructure.scheduler.CampaignPrewarmJob;
import com.xfwang1993.seckill.infrastructure.scheduler.OrderAsyncCompensateJob;
import com.xfwang1993.seckill.infrastructure.scheduler.ReconciliationScheduler;
import com.xfwang1993.seckill.infrastructure.scheduler.RefundRetryJob;
import com.xfwang1993.seckill.infrastructure.scheduler.ReservationRecoveryJob;
import com.xfwang1993.seckill.infrastructure.scheduler.TimeoutOrderVerifyJob;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import jakarta.annotation.PreDestroy;
import net.javacrumbs.shedlock.core.LockProvider;
import net.javacrumbs.shedlock.spring.annotation.EnableSchedulerLock;
import org.apache.ibatis.annotations.Mapper;
import org.mybatis.spring.annotation.MapperScan;
import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.data.redis.autoconfigure.ClientResourcesBuilderCustomizer;
import org.springframework.boot.data.redis.autoconfigure.DataRedisProperties;
import org.springframework.boot.jdbc.autoconfigure.DataSourceProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

import java.time.Duration;
import java.util.Set;

@Configuration(proxyBeanMethods = false)
@Profile("integrations")
@MapperScan(basePackages = "com.xfwang1993.seckill.infrastructure.persistence.mapper", annotationClass = Mapper.class)
@Import({MybatisCampaignRepository.class, MybatisSeckillOrderRepository.class, MybatisAuditEventRepository.class,
        MybatisRefundRecordRepository.class, MybatisReconciliationRepository.class, SpringTransactionAdapter.class})
public class IntegrationsWiringConfiguration {

    private volatile DruidDataSource optionalReadReplicaPool;

    @Bean
    public ClientResourcesBuilderCustomizer lettuceIoThreadsCustomizer(
            @Value("${seckill.redis.lettuce.io-threads:4}") int ioThreads) {
        int threads = Math.max(1, ioThreads);
        return builder -> builder.ioThreadPoolSize(threads);
    }

    @Bean("redisCircuitBreaker")
    CircuitBreaker redisCircuitBreaker(
            @Value("${seckill.redis.circuit-breaker.failure-rate-threshold:50}") float failureRate,
            @Value("${seckill.redis.circuit-breaker.sliding-window-size:20}") int windowSize,
            @Value("${seckill.redis.circuit-breaker.minimum-number-of-calls:10}") int minCalls,
            @Value("${seckill.redis.circuit-breaker.wait-open-seconds:5}") long waitOpenSeconds,
            @Value("${seckill.redis.circuit-breaker.half-open-calls:5}") int halfOpenCalls) {
        CircuitBreakerConfig config = CircuitBreakerConfig.custom()
                .failureRateThreshold(failureRate)
                .slidingWindowSize(windowSize)
                .minimumNumberOfCalls(minCalls)
                .waitDurationInOpenState(Duration.ofSeconds(waitOpenSeconds))
                .permittedNumberOfCallsInHalfOpenState(halfOpenCalls)
                .automaticTransitionFromOpenToHalfOpenEnabled(true)
                .build();
        return CircuitBreaker.of("redis", config);
    }

    @Bean
    RedisQuotaReservationAdapter redisQuotaReservationAdapter(
            StringRedisTemplate redisTemplate, @Qualifier("redisCircuitBreaker") CircuitBreaker redisCircuitBreaker) {
        return new RedisQuotaReservationAdapter(redisTemplate, redisCircuitBreaker);
    }

    @Bean
    RedisTicketCacheAdapter redisTicketCacheAdapter(
            StringRedisTemplate redisTemplate, @Qualifier("redisCircuitBreaker") CircuitBreaker redisCircuitBreaker) {
        return new RedisTicketCacheAdapter(redisTemplate, redisCircuitBreaker);
    }

    @Bean
    RedisUserRateLimitAdapter redisUserRateLimitAdapter(
            StringRedisTemplate redisTemplate, @Qualifier("redisCircuitBreaker") CircuitBreaker redisCircuitBreaker) {
        return new RedisUserRateLimitAdapter(redisTemplate, true, redisCircuitBreaker);
    }

    @Bean(name = "primaryDataSource", destroyMethod = "close")
    @ConfigurationProperties("spring.datasource.druid")
    DruidDataSource primaryDataSource(DataSourceProperties properties) {
        return properties.initializeDataSourceBuilder().type(DruidDataSource.class).build();
    }

    @Bean
    @Primary
    ReadReplicaRoutingDataSource dataSource(
            @Qualifier("primaryDataSource") DruidDataSource primary,
            DataSourceProperties primaryProps,
            @Value("${seckill.datasource.read-replica.url:}") String replicaUrl,
            @Value("${seckill.datasource.read-replica.username:}") String replicaUsername,
            @Value("${seckill.datasource.read-replica.password:}") String replicaPassword,
            @Value("${seckill.datasource.read-replica.fallback-enabled:false}") boolean fallbackEnabled) {
        DruidDataSource replica = null;
        if (replicaUrl != null && !replicaUrl.isBlank()) {
            DruidDataSource pool = new DruidDataSource();
            pool.setUrl(replicaUrl.trim());
            pool.setDriverClassName(primaryProps.determineDriverClassName());
            pool.setUsername(replicaUsername == null || replicaUsername.isBlank() ? primaryProps.getUsername() : replicaUsername);
            pool.setPassword(replicaPassword == null || replicaPassword.isBlank() ? primaryProps.getPassword() : replicaPassword);
            pool.setInitialSize(Math.min(4, Math.max(1, primary.getInitialSize())));
            pool.setMinIdle(Math.min(4, Math.max(1, primary.getMinIdle())));
            pool.setMaxActive(Math.max(8, primary.getMaxActive() / 2));
            pool.setMaxWait(primary.getMaxWait());
            pool.setValidationQuery("SELECT 1");
            pool.setTestWhileIdle(true);
            this.optionalReadReplicaPool = pool;
            replica = pool;
        }
        return new ReadReplicaRoutingDataSource(primary, replica, fallbackEnabled);
    }

    @PreDestroy
    void closeOptionalReplica() {
        DruidDataSource replica = this.optionalReadReplicaPool;
        if (replica != null) {
            replica.close();
        }
    }

    @Bean(destroyMethod = "shutdown")
    RedissonClient redissonClient(DataRedisProperties redis) {
        Config config = new Config();
        String scheme = redis.getSsl().isEnabled() ? "rediss://" : "redis://";
        String password = redis.getPassword() == null || redis.getPassword().isEmpty() ? null : redis.getPassword();
        if (redis.getCluster() != null && !redis.getCluster().getNodes().isEmpty()) {
            String[] nodes = redis.getCluster().getNodes().stream().map(node -> scheme + node).toArray(String[]::new);
            config.useClusterServers().addNodeAddress(nodes).setUsername(redis.getUsername()).setPassword(password);
        } else {
            config.useSingleServer().setAddress(scheme + redis.getHost() + ":" + redis.getPort())
                    .setUsername(redis.getUsername()).setPassword(password);
        }
        return Redisson.create(config);
    }

    @Bean
    DistributedLockPort campaignLock(RedissonClient redisson) {
        return RedisLockConfiguration.createCampaignRedissonLock(redisson);
    }

    @Configuration(proxyBeanMethods = false)
    @Profile("integrations")
    @ConditionalOnProperty(name = "seckill.scheduler.enabled", havingValue = "true")
    @EnableScheduling
    @EnableSchedulerLock(defaultLockAtMostFor = "PT1M")
    @Import({CampaignPrewarmJob.class, TimeoutOrderVerifyJob.class, ReservationRecoveryJob.class,
            OrderAsyncCompensateJob.class, RefundRetryJob.class, ReconciliationScheduler.class})
    static class ScheduledJobs {
        private static final Set<String> DATABASE_JOBS = Set.of(
                "seckill_timeout_verify", "seckill_order_async_compensate", "seckill_refund_retry");

        @Bean
        BacklogSamplerJob backlogSamplerJob(BacklogMetricsSampler sampler) {
            return new BacklogSamplerJob(sampler);
        }

        static final class BacklogSamplerJob {
            private final BacklogMetricsSampler sampler;

            BacklogSamplerJob(BacklogMetricsSampler sampler) {
                this.sampler = sampler;
            }

            @Scheduled(fixedDelay = 5_000L)
            public void sample() {
                sampler.sampleNow();
            }
        }

        @Bean
        ThreadPoolTaskScheduler taskScheduler() {
            // Fixed-delay jobs block their scheduler thread, including time spent under the distributed lock.
            ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();
            scheduler.setPoolSize(10);
            scheduler.setThreadNamePrefix("seckill-scheduler-");
            scheduler.setRemoveOnCancelPolicy(true);
            scheduler.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
            // Early shutdown stops dispatch on ContextClosedEvent. Lifecycle stop then waits for executing
            // jobs at the scheduler phase, before Lettuce (phase 0) and the datasource are stopped.
            scheduler.setWaitForTasksToCompleteOnShutdown(false);
            scheduler.setAwaitTerminationSeconds(20);
            return scheduler;
        }

        @Bean
        LockProvider lockProvider(@Value("${seckill.scheduler.shedlock-provider}") String mode,
                                  RedisConnectionFactory redis, JdbcTemplate jdbc) {
            LockProvider redisProvider = RedisLockConfiguration.createShedLockProvider("redis", redis, jdbc);
            if ("redis".equals(mode)) {
                return redisProvider;
            }
            if (!"jdbc".equals(mode)) {
                throw new IllegalArgumentException("Unknown seckill.scheduler.shedlock-provider: " + mode);
            }
            // T135: Never run runtime DDL on the least-privilege application datasource; provision shedlock
            // externally via ops/shedlock-mysql.sql before switching seckill.scheduler.shedlock-provider=jdbc.
            LockProvider jdbcProvider = RedisLockConfiguration.createShedLockProvider("jdbc", redis, jdbc);
            return configuration -> (DATABASE_JOBS.contains(configuration.getName()) ? jdbcProvider : redisProvider)
                    .lock(configuration);
        }
    }
}
