package com.xfwang1993.seckill.application.campaign;

import com.xfwang1993.seckill.application.port.InventorySystemPort;
import com.xfwang1993.seckill.application.support.Fixtures.Transactions;
import com.xfwang1993.seckill.domain.campaign.CampaignRepository;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static com.xfwang1993.seckill.application.support.Fixtures.*;
import static com.xfwang1993.seckill.domain.shared.BusinessErrorCode.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class CreateCampaignUseCaseTest {
    final CampaignRepository campaigns = mock(CampaignRepository.class);
    final InventorySystemPort inventory = mock(InventorySystemPort.class);
    final Transactions tx = new Transactions();
    final CreateCampaignUseCase create = new CreateCampaignUseCase(campaigns, inventory, tx, () -> 7, CLOCK);
    final CreateCampaignUseCase.Command command = new CreateCampaignUseCase.Command(
            "books", NOW.plusSeconds(300), NOW.plusSeconds(600), List.of(SKU));

    @Test void commitsOnlyAfterExternalExistenceCheck() {
        when(inventory.batchGetSkuInfo(List.of("book"))).thenAnswer(call -> {
            assertFalse(tx.active);
            return Map.of("book", new InventorySystemPort.SkuDisplayInfo("book", "Title", null, true));
        });
        doAnswer(call -> { assertTrue(tx.active); return null; }).when(campaigns).saveNew(any());
        var campaign = create.execute(command);
        verify(campaigns).saveNew(campaign);
        assertEquals(1, campaign.skus().getFirst().perUserLimit());
        verify(inventory).batchGetSkuInfo(List.of("book"));
        verifyNoMoreInteractions(inventory);
    }

    @Test void missingSkuAndDependencyFailureCannotPersistPartialCampaign() {
        when(inventory.batchGetSkuInfo(any())).thenReturn(Map.of()).thenThrow(new IllegalStateException("offline"));
        var invalid = assertError(INVALID_PARAMETER, () -> create.execute(command));
        assertEquals("skus[0].skuId", invalid.details().getFirst().field());
        assertError(DEPENDENCY_UNAVAILABLE, () -> create.execute(command));
        verifyNoInteractions(campaigns);
    }
}
