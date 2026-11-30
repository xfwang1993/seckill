package com.xfwang1993.seckill.domain.shared;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class BusinessKeyTest {

    @Test
    void plainIdentifiersRemainBackwardCompatibleWithLegacyRedisKeys() {
        BusinessKey key = new BusinessKey("u_10086", 738290L, "SKU-001");
        assertEquals("seckill:rl:{u_10086}", key.redisRateLimitKey());
        assertEquals("seckill:bk:{u_10086}:738290:SKU-001", key.redisBusinessKey());
        assertEquals("u_10086|738290|SKU-001", key.compositeKey());
        assertEquals("seckill:stock:{738290:SKU-001}", BusinessKey.stockRedisKey(738290L, "SKU-001"));
        assertEquals("seckill:resv:{738290:SKU-001}", BusinessKey.reservationRedisKey(738290L, "SKU-001"));
        assertEquals("seckill:restored:{738290:SKU-001}", BusinessKey.restoredSetRedisKey(738290L, "SKU-001"));
    }

    @Test
    void specialCharactersNeverCollideAndPreserveRedisClusterHashTagSlot() {
        BusinessKey a = new BusinessKey("u1}:1:s1", 2L, "s2");
        BusinessKey b = new BusinessKey("u1", 1L, "s1}:2:s2");
        assertNotEquals(a.redisBusinessKey(), b.redisBusinessKey());
        assertNotEquals(a.compositeKey(), b.compositeKey());

        BusinessKey pipeA = new BusinessKey("u|1", 2L, "s");
        BusinessKey pipeB = new BusinessKey("u", 1L, "2|s");
        assertNotEquals(pipeA.compositeKey(), pipeB.compositeKey());
        assertNotEquals(pipeA.redisBusinessKey(), pipeB.redisBusinessKey());

        // Leading '}' must NOT create empty '{}' hash tag which would break Redis Cluster colocation.
        BusinessKey closingBrace = new BusinessKey("}evil:user|{1}%25", 9L, "sku:}1|2%");
        assertEquals(extractHashTag(closingBrace.redisRateLimitKey()), extractHashTag(closingBrace.redisBusinessKey()));
        assertFalse(extractHashTag(closingBrace.redisRateLimitKey()).isEmpty());
        assertEquals("}evil:user|{1}%25", BusinessKey.decodeComponent(BusinessKey.encodeComponent("}evil:user|{1}%25")));
        assertEquals("sku:}1|2%", BusinessKey.decodeComponent(BusinessKey.encodeComponent("sku:}1|2%")));
        assertEquals("用户:{A}|B", BusinessKey.decodeComponent(BusinessKey.encodeComponent("用户:{A}|B")));
    }

    private static String extractHashTag(String redisKey) {
        int open = redisKey.indexOf('{');
        int close = redisKey.indexOf('}', open + 1);
        assertTrue(open >= 0 && close > open, "Expected non-empty hash tag in " + redisKey);
        return redisKey.substring(open + 1, close);
    }
}
