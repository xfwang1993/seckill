package com.xfwang1993.seckill.infrastructure.cache;

import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;
import org.junit.jupiter.api.Test;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Verifies T128: Redisson finally unlock exceptions are logged & isolated without masking business results or exceptions.
 */
class RedisLockConfigurationIT {

    @Test
    void unlockFailureDoesNotMaskSuccessOrBusinessException() throws Exception {
        RedissonClient redisson = mock(RedissonClient.class);
        RLock rlock = mock(RLock.class);
        when(redisson.getLock(anyString())).thenReturn(rlock);
        when(rlock.tryLock(anyLong(), anyLong(), eq(TimeUnit.MILLISECONDS))).thenReturn(true);
        when(rlock.isHeldByCurrentThread()).thenReturn(true);
        doThrow(new RuntimeException("redis-unlock-boom")).when(rlock).unlock();

        var lockPort = RedisLockConfiguration.createCampaignRedissonLock(redisson);
        String ok = lockPort.executeWithCampaignLock(1L, Duration.ofSeconds(1), Duration.ofSeconds(5), () -> "done");
        assertEquals("done", ok);

        DomainException ex = assertThrows(DomainException.class, () ->
                lockPort.executeWithCampaignLock(1L, Duration.ofSeconds(1), Duration.ofSeconds(5), () -> {
                    throw new DomainException(BusinessErrorCode.INVALID_STATE, "locked");
                }));
        assertEquals(BusinessErrorCode.INVALID_STATE, ex.errorCode());
    }
}
