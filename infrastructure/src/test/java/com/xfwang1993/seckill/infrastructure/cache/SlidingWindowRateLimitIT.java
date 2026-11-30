package com.xfwang1993.seckill.infrastructure.cache;

import com.xfwang1993.seckill.application.port.UserRateLimitPort.Outcome;
import com.xfwang1993.seckill.domain.shared.BusinessKey;
import com.xfwang1993.seckill.infrastructure.MiddlewareFixtureIT;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Verifies AC-17 & T115: global 5 req/s sliding window using Redis shard TIME across skewed nodes,
 * steady 3 req/s zero false-positive rate, and 20 req/s burst rejection rate >= 99%.
 */
public class SlidingWindowRateLimitIT extends MiddlewareFixtureIT {

    @Test
    void oneGlobalWindowAcrossSkewedNodesAndSkus() throws Exception {
        var nodes = List.of(
                new RedisUserRateLimitAdapter(redis, true),
                new RedisUserRateLimitAdapter(redis, true),
                new RedisUserRateLimitAdapter(redis, true));
        // Simulate severe cross-node app-clock skew (+30s / -45s): Redis TIME must keep one consistent window.
        Instant[] skewedNodeClocks = {
                clock.instant(),
                clock.instant().plusSeconds(30),
                clock.instant().minusSeconds(45)
        };
        AtomicInteger rejected = new AtomicInteger();
        concurrent(20, i -> {
            var key = new BusinessKey("burst", 1L, "sku-" + i);
            var node = nodes.get(i % nodes.size());
            if (node.checkRateLimitAndDedup(key, 0, false, skewedNodeClocks[i % skewedNodeClocks.length]).outcome() == Outcome.RATE_LIMITED) {
                rejected.incrementAndGet();
            }
            assertTrue(node.findBusinessKeyValue(key).isEmpty());
        });
        assertEquals(15, rejected.get());

        // Deterministic AC-17 steady 3 req/s over 30 requests (0% false positive <= 0.1%).
        var deterministic = new RedisUserRateLimitAdapter(redis, false);
        var key = new BusinessKey("steady", 1L, SKU);
        for (int i = 0; i < 30; i++) {
            assertEquals(Outcome.PASSED_NO_HOLD, deterministic.checkRateLimitAndDedup(key, 0, false, clock.instant()).outcome());
            clock.advance(Duration.ofMillis(334));
        }
    }
}
