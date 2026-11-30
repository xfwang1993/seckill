package com.xfwang1993.seckill.application.campaign;

import com.xfwang1993.seckill.application.port.*;
import com.xfwang1993.seckill.application.support.Fixtures.Transactions;
import com.xfwang1993.seckill.domain.campaign.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Optional;
import java.util.function.Supplier;

import static com.xfwang1993.seckill.application.support.Fixtures.*;
import static com.xfwang1993.seckill.domain.shared.BusinessErrorCode.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class CancelCampaignUseCaseTest {
    final CampaignRepository campaigns = mock(CampaignRepository.class);
    final CampaignCachePort cache = mock(CampaignCachePort.class);
    final DistributedLockPort lock = mock(DistributedLockPort.class);
    final CancelCampaignUseCase cancel = new CancelCampaignUseCase(campaigns, lock, cache, new Transactions(), CLOCK);

    @BeforeEach void lockCampaign() {
        when(lock.executeWithCampaignLock(eq(7L), any(), any(), any()))
                .thenAnswer(call -> call.<Supplier<?>>getArgument(3).get());
    }

    @Test void cancelsTenMinutesBeforeStartWithVersionAndCutoffGuard() {
        when(campaigns.findById(7)).thenReturn(Optional.of(campaign(7, NOW.plusSeconds(600), NOW.plusSeconds(700))));
        when(campaigns.cancelGuarded(7, NOW, 0, NOW.plusSeconds(300))).thenReturn(true, false);
        assertEquals(CampaignStatus.CANCELED, cancel.execute(7).statusAt(NOW));
        verify(cache).evictCampaignMetadata(7);
        assertError(INVALID_STATE, () -> cancel.execute(7));
    }

    @ParameterizedTest @ValueSource(ints = {180, 0, -150})
    void rejectsLockedStartedAndEnded(int offset) {
        when(campaigns.findById(7)).thenReturn(Optional.of(campaign(7, NOW.plusSeconds(offset), NOW.plusSeconds(offset + 100))));
        assertError(INVALID_STATE, () -> cancel.execute(7));
        verify(campaigns, never()).cancelGuarded(anyLong(), any(), anyLong(), any());
    }
}
