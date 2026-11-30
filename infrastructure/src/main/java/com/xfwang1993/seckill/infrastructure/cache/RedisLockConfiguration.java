package com.xfwang1993.seckill.infrastructure.cache;

import com.xfwang1993.seckill.application.port.DistributedLockPort;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;
import net.javacrumbs.shedlock.core.LockProvider;
import net.javacrumbs.shedlock.provider.jdbctemplate.JdbcTemplateLockProvider;
import net.javacrumbs.shedlock.provider.redis.spring.RedisLockProvider;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Low-frequency distributed lock adapters (T016, F11):
 * - Redisson {@code RLock} strictly restricted to ops campaign update/cancel & T-5m pre-warm mutex;
 * - ShedLock {@link LockProvider} defaulting to Redis ({@code seckill:shedlock:*}) with optional JDBC toggle
 *   for pure-DB schedulers if strict isolation from extended Redis outages is required.
 */
public final class RedisLockConfiguration {

    private static final Logger log = LoggerFactory.getLogger(RedisLockConfiguration.class);

    private RedisLockConfiguration() {
    }

    public static DistributedLockPort createCampaignRedissonLock(RedissonClient redissonClient) {
        Objects.requireNonNull(redissonClient, "redissonClient must not be null");
        return new DistributedLockPort() {
            @Override
            public <T> T executeWithCampaignLock(long campaignId, Duration waitTime, Duration leaseTime, Supplier<T> action) {
                String lockKey = "seckill:lock:ops:campaign:{" + campaignId + "}";
                RLock lock = redissonClient.getLock(lockKey);
                boolean acquired;
                try {
                    acquired = lock.tryLock(waitTime.toMillis(), leaseTime.toMillis(), TimeUnit.MILLISECONDS);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    throw new DomainException(BusinessErrorCode.DEPENDENCY_UNAVAILABLE, "获取活动分布式锁中断", ex);
                } catch (RuntimeException ex) {
                    throw new DomainException(BusinessErrorCode.DEPENDENCY_UNAVAILABLE, "分布式锁依赖不可用", ex);
                }
                if (!acquired) {
                    throw new DomainException(BusinessErrorCode.DEPENDENCY_UNAVAILABLE, "活动正在被其他任务操作，请稍后重试");
                }
                try {
                    return action.get();
                } finally {
                    try {
                        if (lock.isHeldByCurrentThread()) {
                            lock.unlock();
                        }
                    } catch (RuntimeException ex) {
                        log.warn("event=campaign_lock_unlock_failed campaignId={} lockKey={}", campaignId, lockKey, ex);
                    }
                }
            }
        };
    }

    public static LockProvider createShedLockProvider(
            String providerMode,
            RedisConnectionFactory redisConnectionFactory,
            JdbcTemplate jdbcTemplate) {
        if ("jdbc".equalsIgnoreCase(providerMode) && jdbcTemplate != null) {
            return new JdbcTemplateLockProvider(jdbcTemplate);
        }
        return new RedisLockProvider(redisConnectionFactory, "seckill", "seckill:shedlock");
    }
}
