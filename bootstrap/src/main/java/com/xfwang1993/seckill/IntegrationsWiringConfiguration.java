package com.xfwang1993.seckill;

import com.alibaba.druid.pool.DruidDataSource;
import com.xfwang1993.seckill.application.port.DistributedLockPort;
import com.xfwang1993.seckill.infrastructure.cache.RedisLockConfiguration;
import com.xfwang1993.seckill.infrastructure.cache.RedisQuotaReservationAdapter;
import com.xfwang1993.seckill.infrastructure.cache.RedisTicketCacheAdapter;
import com.xfwang1993.seckill.infrastructure.cache.RedisUserRateLimitAdapter;
import com.xfwang1993.seckill.infrastructure.persistence.MybatisAuditEventRepository;
import com.xfwang1993.seckill.infrastructure.persistence.MybatisCampaignRepository;
import com.xfwang1993.seckill.infrastructure.persistence.MybatisReconciliationRepository;
import com.xfwang1993.seckill.infrastructure.persistence.MybatisRefundRecordRepository;
import com.xfwang1993.seckill.infrastructure.persistence.MybatisSeckillOrderRepository;
import com.xfwang1993.seckill.infrastructure.persistence.SpringTransactionAdapter;
import com.xfwang1993.seckill.infrastructure.scheduler.CampaignPrewarmJob;
import com.xfwang1993.seckill.infrastructure.scheduler.OrderAsyncCompensateJob;
import com.xfwang1993.seckill.infrastructure.scheduler.ReconciliationScheduler;
import com.xfwang1993.seckill.infrastructure.scheduler.RefundRetryJob;
import com.xfwang1993.seckill.infrastructure.scheduler.ReservationRecoveryJob;
import com.xfwang1993.seckill.infrastructure.scheduler.TimeoutOrderVerifyJob;
import net.javacrumbs.shedlock.core.LockProvider;
import net.javacrumbs.shedlock.spring.annotation.EnableSchedulerLock;
import org.apache.ibatis.annotations.Mapper;
import org.mybatis.spring.annotation.MapperScan;
import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.data.redis.autoconfigure.DataRedisProperties;
import org.springframework.boot.jdbc.autoconfigure.DataSourceProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

import java.util.Set;

@Configuration(proxyBeanMethods = false)
@Profile("integrations")
@MapperScan(basePackages = "com.xfwang1993.seckill.infrastructure.persistence.mapper", annotationClass = Mapper.class)
@Import({MybatisCampaignRepository.class, MybatisSeckillOrderRepository.class, MybatisAuditEventRepository.class,
        MybatisRefundRecordRepository.class, MybatisReconciliationRepository.class, SpringTransactionAdapter.class,
        RedisQuotaReservationAdapter.class, RedisTicketCacheAdapter.class, RedisUserRateLimitAdapter.class})
class IntegrationsWiringConfiguration {
    @Bean(destroyMethod = "close")
    @ConfigurationProperties("spring.datasource.druid")
    DruidDataSource dataSource(DataSourceProperties properties) {
        return properties.initializeDataSourceBuilder().type(DruidDataSource.class).build();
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
            // Only provision this infrastructure table when the optional JDBC mode is selected.
            jdbc.execute("""
                    CREATE TABLE IF NOT EXISTS shedlock (name VARCHAR(64) PRIMARY KEY,
                    lock_until TIMESTAMP(3) NOT NULL, locked_at TIMESTAMP(3) NOT NULL,
                    locked_by VARCHAR(255) NOT NULL)
                    """);
            LockProvider jdbcProvider = RedisLockConfiguration.createShedLockProvider("jdbc", redis, jdbc);
            return configuration -> (DATABASE_JOBS.contains(configuration.getName()) ? jdbcProvider : redisProvider)
                    .lock(configuration);
        }
    }
}
