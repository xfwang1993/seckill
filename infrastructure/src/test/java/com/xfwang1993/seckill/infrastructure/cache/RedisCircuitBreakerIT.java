package com.xfwang1993.seckill.infrastructure.cache;

import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.BusinessKey;
import com.xfwang1993.seckill.domain.shared.DomainException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.Duration;
import java.util.List;
import java.util.OptionalInt;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Verifies T126: Redis adapters share configured Resilience4j CircuitBreaker, fast-fail with SYSTEM_BUSY
 * when open without hammering Redis, and recover cleanly in half-open state.
 */
class RedisCircuitBreakerIT {

    @Test
    @SuppressWarnings("unchecked")
    void opensFastOnSustainedRedisFailuresAndRecoversInHalfOpen() throws Exception {
        StringRedisTemplate template = mock(StringRedisTemplate.class);
        ValueOperations<String, String> values = mock(ValueOperations.class);
        when(template.opsForValue()).thenReturn(values);
        when(values.get(anyString())).thenThrow(new RedisConnectionFailureException("connection refused"));

        CircuitBreaker cb = CircuitBreaker.of("redis-test", CircuitBreakerConfig.custom()
                .failureRateThreshold(50f)
                .slidingWindowSize(4)
                .minimumNumberOfCalls(4)
                .waitDurationInOpenState(Duration.ofMillis(80))
                .permittedNumberOfCallsInHalfOpenState(2)
                .automaticTransitionFromOpenToHalfOpenEnabled(false)
                .build());

        RedisQuotaReservationAdapter quota = new RedisQuotaReservationAdapter(template, cb);
        RedisUserRateLimitAdapter rate = new RedisUserRateLimitAdapter(template, true, cb);
        RedisTicketCacheAdapter tickets = new RedisTicketCacheAdapter(template, cb);

        for (int i = 0; i < 4; i++) {
            assertThrows(RedisConnectionFailureException.class, () -> quota.getCurrentStock(1L, "sku-1"));
        }
        assertEquals(CircuitBreaker.State.OPEN, cb.getState());

        // Subsequent calls across ALL 3 adapters fast-fail immediately with SYSTEM_BUSY without calling Redis!
        DomainException qEx = assertThrows(DomainException.class, () -> quota.getCurrentStock(1L, "sku-1"));
        assertEquals(BusinessErrorCode.SYSTEM_BUSY, qEx.errorCode());
        DomainException rEx = assertThrows(DomainException.class,
                () -> rate.findBusinessKeyValue(new BusinessKey("u1", 1L, "sku-1")));
        assertEquals(BusinessErrorCode.SYSTEM_BUSY, rEx.errorCode());
        DomainException tEx = assertThrows(DomainException.class, () -> tickets.find(100L));
        assertEquals(BusinessErrorCode.SYSTEM_BUSY, tEx.errorCode());
        verify(values, times(4)).get(anyString());

        // After waitDurationInOpenState, half-open permits probe and closes circuit upon recovery.
        Thread.sleep(100);
        doReturn("7").when(values).get(anyString());
        assertEquals(OptionalInt.of(7), quota.getCurrentStock(1L, "sku-1"));
        assertEquals(OptionalInt.of(7), quota.getCurrentStock(1L, "sku-1"));
        assertEquals(CircuitBreaker.State.CLOSED, cb.getState());
        doReturn(List.of("7")).when(values).multiGet(List.of(BusinessKey.stockRedisKey(1L, "sku-1")));
        assertEquals(7, quota.getCurrentStocks(1L, List.of("sku-1")).get("sku-1"));
    }
}
