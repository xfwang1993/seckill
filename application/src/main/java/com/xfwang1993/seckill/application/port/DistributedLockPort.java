package com.xfwang1993.seckill.application.port;

import java.time.Duration;
import java.util.function.Supplier;

/**
 * Low-frequency distributed lock port used ONLY for campaign ops modification/cancel and T-5m pre-warm
 * mutual exclusion ({@code seckill:lock:ops:campaign:{campaignId}}); strictly forbidden on C-end hot paths.
 */
public interface DistributedLockPort {

    <T> T executeWithCampaignLock(long campaignId, Duration waitTime, Duration leaseTime, Supplier<T> action);
}
