package com.xfwang1993.seckill.infrastructure.cache;

import com.xfwang1993.seckill.application.port.UserRateLimitPort.Outcome;
import com.xfwang1993.seckill.domain.shared.BusinessKey;
import com.xfwang1993.seckill.infrastructure.MiddlewareFixtureIT;
import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

public class SlidingWindowRateLimitIT extends MiddlewareFixtureIT {
    @Test
    void oneGlobalWindowAcrossNodesAndSkus() throws Exception {
        var nodes = List.of(limiter, new RedisUserRateLimitAdapter(redis), new RedisUserRateLimitAdapter(redis));
        AtomicInteger rejected = new AtomicInteger();
        concurrent(20, i -> {
            var key = new BusinessKey("burst", 1L, "sku-" + i);
            var node = nodes.get(i % nodes.size());
            if (node.checkRateLimitAndDedup(key, 0, false, clock.instant()).outcome() == Outcome.RATE_LIMITED) {
                rejected.incrementAndGet();
            }
            assertTrue(node.findBusinessKeyValue(key).isEmpty());
        });
        assertEquals(15, rejected.get());
        var key = new BusinessKey("steady", 1L, SKU);
        for (int i = 0; i < 30; i++) {
            assertEquals(Outcome.PASSED_NO_HOLD, limiter.checkRateLimitAndDedup(key, 0, false, clock.instant()).outcome());
            clock.advance(Duration.ofMillis(334));
        }
    }
}
