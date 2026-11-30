package com.xfwang1993.seckill.application.campaign;

import com.xfwang1993.seckill.application.port.*;
import com.xfwang1993.seckill.application.support.Fixtures.Transactions;
import com.xfwang1993.seckill.domain.campaign.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

import static com.xfwang1993.seckill.application.support.Fixtures.*;
import static com.xfwang1993.seckill.domain.shared.BusinessErrorCode.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class UpdateCampaignUseCaseTest {
    final CampaignRepository campaigns = mock(CampaignRepository.class);
    final InventorySystemPort inventory = mock(InventorySystemPort.class);
    final DistributedLockPort lock = mock(DistributedLockPort.class);
    final CampaignCachePort cache = mock(CampaignCachePort.class);
    final UpdateCampaignUseCase update = new UpdateCampaignUseCase(campaigns, inventory, lock, cache, new Transactions(), CLOCK);
    final UpdateCampaignUseCase.Command change = new UpdateCampaignUseCase.Command(7, "New sale", NOW.plusSeconds(1800),
            NOW.plusSeconds(3000), List.of(new Campaign.SkuSpec("tea", "3.75", 12)));

    @BeforeEach void runUnderLock() {
        when(lock.executeWithCampaignLock(eq(7L), any(), any(), any()))
                .thenAnswer(call -> call.<Supplier<?>>getArgument(3).get());
    }

    @Test void completeReplacementAndOptimisticRace() {
        when(campaigns.findById(7)).thenReturn(Optional.of(campaign(7, NOW.plusSeconds(1200), NOW.plusSeconds(2400))));
        when(inventory.batchGetSkuInfo(List.of("tea"))).thenReturn(Map.of("tea", new InventorySystemPort.SkuDisplayInfo("tea", "Tea", null, true)));
        when(campaigns.replaceAllGuarded(any(), eq(0L), eq(NOW.plusSeconds(300)))).thenReturn(true, false);
        var result = update.execute(change);
        assertTrue(result.findSku("book").isEmpty());
        assertEquals(12, result.requireSku("tea").remainingStock());
        assertEquals("New sale", result.name());
        assertError(INVALID_STATE, () -> update.execute(change));
        verify(cache).evictCampaignMetadata(7);
    }

    @Test void missingReplacementSkuPreservesExistingConfiguration() {
        when(campaigns.findById(7)).thenReturn(Optional.of(campaign(7, NOW.plusSeconds(1200), NOW.plusSeconds(2400))));
        assertError(INVALID_PARAMETER, () -> update.execute(change));
        verify(campaigns, never()).replaceAllGuarded(any(), anyLong(), any());
        verifyNoInteractions(cache);
    }

    @ParameterizedTest @ValueSource(ints = {180, 0, -120})
    void lockedStartedAndEndedRejectReplacement(int startOffset) {
        when(campaigns.findById(7)).thenReturn(Optional.of(campaign(7, NOW.plusSeconds(startOffset), NOW.plusSeconds(startOffset + 100))));
        assertError(INVALID_STATE, () -> update.execute(change));
        verifyNoInteractions(inventory, cache);
    }
}
