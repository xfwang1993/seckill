package com.xfwang1993.seckill.infrastructure.standalone;

import com.xfwang1993.seckill.application.port.DistributedLockPort;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

/**
 * Default standalone per-campaign lock adapter used when Redis/Redisson is not enabled.
 */
public final class StandaloneLockAdapter implements DistributedLockPort {

    private final Map<Long, ReentrantLock> locks = new ConcurrentHashMap<>();
    private final AtomicBoolean unavailable = new AtomicBoolean(false);

    public void setUnavailable(boolean unavailable) {
        this.unavailable.set(unavailable);
    }

    @Override
    public <T> T executeWithCampaignLock(long campaignId, Duration waitTime, Duration leaseTime, Supplier<T> action) {
        if (unavailable.get()) {
            throw new DomainException(BusinessErrorCode.DEPENDENCY_UNAVAILABLE, "分布式锁服务暂不可用");
        }
        ReentrantLock lock = locks.computeIfAbsent(campaignId, id -> new ReentrantLock());
        boolean acquired;
        try {
            acquired = lock.tryLock(waitTime.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new DomainException(BusinessErrorCode.DEPENDENCY_UNAVAILABLE, "获取活动操作锁被中断", ex);
        }
        if (!acquired) {
            throw new DomainException(BusinessErrorCode.DEPENDENCY_UNAVAILABLE, "活动正在被其他操作修改，请稍后重试");
        }
        try {
            return action.get();
        } finally {
            lock.unlock();
        }
    }
}
