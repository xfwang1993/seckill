package com.xfwang1993.seckill.domain.campaign;

import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class CampaignTest {
    private static final Instant NOW = Instant.parse("2026-11-29T03:00:00Z");
    private static final Instant START = NOW.plusSeconds(300);
    private static final Instant END = START.plusSeconds(60);
    private static final Campaign.SkuSpec SKU = new Campaign.SkuSpec("book", "8.90", 100);

    private Campaign create(Instant start, Instant end, List<Campaign.SkuSpec> skus) {
        return Campaign.createNew(7, "books", start, end, skus, NOW);
    }

    @Test void derivedStatusAndFiveMinuteLockHaveExactBoundaries() {
        var c = create(START, END, List.of(SKU));
        assertEquals(CampaignStatus.NOT_STARTED, c.statusAt(START.minusMillis(1)));
        assertEquals(CampaignStatus.IN_PROGRESS, c.statusAt(START));
        assertEquals(CampaignStatus.IN_PROGRESS, c.statusAt(END.minusMillis(1)));
        assertEquals(CampaignStatus.ENDED, c.statusAt(END));
        assertTrue(c.isLockedAt(NOW));
        assertFalse(c.isLockedAt(NOW.minusMillis(1)));
        assertEquals(1, c.requireSku("book").perUserLimit());
        assertEquals(100, c.requireSku("book").remainingStock());
    }

    @Test void rejectsInvalidWindowAndSkuCardinality() {
        assertThrows(DomainException.class, () -> create(START.minusMillis(1), END, List.of(SKU)));
        assertThrows(DomainException.class, () -> create(START, START, List.of(SKU)));
        assertThrows(DomainException.class, () -> create(START, END, List.of()));
        assertThrows(DomainException.class, () -> create(START, END, List.of(SKU, SKU)));
        assertThrows(DomainException.class, () -> create(START, END, Collections.nCopies(301, SKU)));
    }

    @ParameterizedTest @ValueSource(ints = {0, -1, 101})
    void rejectsBadStock(int stock) {
        var error = assertThrows(DomainException.class,
                () -> create(START, END, List.of(new Campaign.SkuSpec("book", "2.00", stock))));
        assertEquals(BusinessErrorCode.INVALID_PARAMETER, error.errorCode());
        assertEquals("skus[0].totalStock", error.details().getFirst().field());
    }

    @ParameterizedTest @ValueSource(strings = {"0", "-1", "4.333", "1e2", "99999999999.00"})
    void rejectsPriceOutsideDatabaseContract(String price) {
        assertThrows(DomainException.class,
                () -> create(START, END, List.of(new Campaign.SkuSpec("book", price, 1))));
    }

    @Test void allLedgerTransitionsConserveInventory() {
        var initial = create(START, END, List.of(SKU)).requireSku("book");
        var pending = initial.withDeductedOne();
        var paid = pending.withConfirmedPaidOne().withExternalDeductedOne();
        assertEquals(1, paid.soldStock());
        assertEquals(1, paid.externalDeductedStock());
        assertEquals(100, paid.soldStock() + paid.pendingStock() + paid.remainingStock());
        assertEquals(100, pending.withRestoredOne().remainingStock());
        assertThrows(IllegalStateException.class, paid::withExternalDeductedOne);
        assertThrows(IllegalStateException.class, initial::withRestoredOne);
    }
}
