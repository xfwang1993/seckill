package com.xfwang1993.seckill.infrastructure.campaign;

import com.xfwang1993.seckill.application.campaign.UpdateCampaignUseCase;
import com.xfwang1993.seckill.application.port.DistributedLockPort;
import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;
import com.xfwang1993.seckill.infrastructure.MiddlewareFixtureIT;
import com.xfwang1993.seckill.infrastructure.cache.RedisLockConfiguration;
import com.xfwang1993.seckill.infrastructure.scheduler.CampaignPrewarmJob;
import org.junit.jupiter.api.Test;
import org.redisson.Redisson;
import org.redisson.config.Config;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.*;

class CampaignPrewarmContentionIT extends MiddlewareFixtureIT {
    @Test void editAndPrewarmRecheckImmutableWindowAfterAcquiringSameRedisLock() throws Exception {
        var now = clock.instant();
        var campaign = Campaign.createNew(ids.nextId(), "sale", now.plusSeconds(301), now.plusSeconds(1000),
                List.of(new Campaign.SkuSpec(SKU, "4.99", 3)), now);
        tx.executeInTransactionWithoutResult(() -> campaigns.saveNew(campaign));
        var connection = (LettuceConnectionFactory) redis.getConnectionFactory();
        Config config = new Config();
        config.useSingleServer().setAddress("redis://" + connection.getHostName() + ":" + connection.getPort());
        var redisson = Redisson.create(config);
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var lock = RedisLockConfiguration.createCampaignRedissonLock(redisson);
            CountDownLatch waiting = new CountDownLatch(2);
            var observedLock = new DistributedLockPort() {
                @Override public <T> T executeWithCampaignLock(long id, Duration wait, Duration lease, Supplier<T> action) {
                    assertEquals(campaign.campaignId(), id);
                    waiting.countDown();
                    return lock.executeWithCampaignLock(id, wait, lease, action);
                }
            };
            var update = new UpdateCampaignUseCase(campaigns, inventory, observedLock, cache, tx, clock);
            var prewarm = new CampaignPrewarmJob(campaigns, quota, observedLock, clock);
            var owner = redisson.getLock("seckill:lock:ops:campaign:{" + campaign.campaignId() + "}");
            owner.lock(10, TimeUnit.SECONDS);
            var updateResult = workers.submit(() -> assertThrows(DomainException.class,
                    () -> update.execute(new UpdateCampaignUseCase.Command(campaign.campaignId(), "edit",
                            now.plusSeconds(900), now.plusSeconds(1800), List.of(new Campaign.SkuSpec(SKU, "4.99", 50))))));
            var warmResult = workers.submit(prewarm::run);
            try {
                assertTrue(waiting.await(2, TimeUnit.SECONDS));
                clock.advance(Duration.ofSeconds(1));
            } finally {
                owner.unlock();
            }
            assertEquals(BusinessErrorCode.INVALID_STATE, updateResult.get(5, TimeUnit.SECONDS).errorCode());
            warmResult.get(5, TimeUnit.SECONDS);
            assertEquals(3, quota.getCurrentStock(campaign.campaignId(), SKU).orElseThrow());
        } finally {
            redisson.shutdown();
        }
    }
}
