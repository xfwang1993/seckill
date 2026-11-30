package com.xfwang1993.seckill.application.purchase;

import com.xfwang1993.seckill.application.port.*;
import com.xfwang1993.seckill.application.support.Fixtures.Transactions;
import com.xfwang1993.seckill.domain.audit.AuditEventRepository;
import com.xfwang1993.seckill.domain.campaign.*;
import com.xfwang1993.seckill.domain.order.SeckillOrderRepository;
import com.xfwang1993.seckill.domain.purchase.SignedTicketCodec;
import com.xfwang1993.seckill.domain.purchase.TicketStatus;
import com.xfwang1993.seckill.domain.shared.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;

import static com.xfwang1993.seckill.application.support.Fixtures.*;
import static com.xfwang1993.seckill.domain.shared.BusinessErrorCode.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class SubmitPurchaseUseCaseTest {
    final CampaignRepository campaigns = mock(CampaignRepository.class);
    final SeckillOrderRepository orders = mock(SeckillOrderRepository.class);
    final AuditEventRepository audits = mock(AuditEventRepository.class);
    final CampaignCachePort cache = mock(CampaignCachePort.class);
    final UserRateLimitPort rate = mock(UserRateLimitPort.class);
    final QuotaReservationPort quota = mock(QuotaReservationPort.class);
    final TicketCachePort tickets = mock(TicketCachePort.class);
    final PurchaseQueuePort queue = mock(PurchaseQueuePort.class);
    final Transactions tx = new Transactions();
    final SignedTicketCodec codec = new SignedTicketCodec("tests-only-secret-material");
    final SubmitPurchaseUseCase submit = new SubmitPurchaseUseCase(campaigns, orders, audits, cache, rate, quota, tickets,
            queue, tx, mock(PurchaseMetricsPort.class), codec, () -> 44, CLOCK);
    final BusinessKey key = new BusinessKey("buyer", 7, "book");
    final SubmitPurchaseUseCase.Command command = new SubmitPurchaseUseCase.Command("buyer", 7, "book", "trace");

    @BeforeEach void setAdmissionDecisions() {
        when(cache.getCachedCampaignMetadata(anyLong(), any())).thenReturn(Optional.empty());
        when(cache.getActiveBuyerIds(anyLong(), anyString(), any())).thenReturn(Set.of());
        when(rate.checkRateLimitAndDedup(any(), anyLong(), eq(false), any()))
                .thenReturn(new UserRateLimitPort.CheckResult(UserRateLimitPort.Outcome.PASSED_NO_HOLD, null));
        when(rate.checkRateLimitAndDedup(any(), anyLong(), eq(true), any()))
                .thenReturn(new UserRateLimitPort.CheckResult(UserRateLimitPort.Outcome.ACQUIRED, null));
        when(rate.acquireInFlightHold(any(), anyLong(), any()))
                .thenReturn(new UserRateLimitPort.CheckResult(UserRateLimitPort.Outcome.ACQUIRED, null));
        when(rate.commitQueuedHold(any(), anyLong())).thenReturn(true);
    }

    @Test void authenticationAndInputValidationPrecedeRateAndActivityErrors() {
        assertError(UNAUTHENTICATED, () -> submit.execute(new SubmitPurchaseUseCase.Command(null, -1, null, null)));
        assertError(INVALID_PARAMETER, () -> submit.execute(new SubmitPurchaseUseCase.Command("buyer", -1, null, null)));
        verifyNoInteractions(rate, cache, quota, tickets, queue);
    }

    @Test void rateAndDuplicateTakePrecedenceOverEnded() {
        var ended = campaign(7, NOW.minusSeconds(60), NOW);
        when(cache.getCampaignMetadata(eq(7L), any(), any())).thenReturn(Optional.of(ended));
        when(rate.checkRateLimitAndDedup(key, 0, false, NOW))
                .thenReturn(new UserRateLimitPort.CheckResult(UserRateLimitPort.Outcome.RATE_LIMITED, null),
                        new UserRateLimitPort.CheckResult(UserRateLimitPort.Outcome.DUPLICATE, "QUEUED:55"));
        assertError(TOO_MANY_REQUESTS, () -> submit.execute(command));
        assertEquals("55", submit.execute(command).ticketId());
        verifyNoInteractions(queue, quota);
        verify(tickets, never()).putQueued(any(), any());
        verify(tickets, never()).putTerminal(any(), any());
    }

    @Test void rateLimitPrecedesUncachedDatabaseErrors() {
        when(cache.getCampaignMetadata(eq(999L), any(), any())).thenThrow(new IllegalStateException("db down"));
        when(rate.checkRateLimitAndDedup(new BusinessKey("buyer", 999, "book"), 0, false, NOW))
                .thenReturn(new UserRateLimitPort.CheckResult(UserRateLimitPort.Outcome.RATE_LIMITED, null));
        assertError(TOO_MANY_REQUESTS, () -> submit.execute(new SubmitPurchaseUseCase.Command("buyer", 999, "book", "t")));
        verify(cache, never()).getCampaignMetadata(eq(999L), any(), any());
    }

    @Test void signedFailuresAreQueryableAndDoNotAcquireQuotaOrPublish() {
        Campaign future = campaign(7, NOW.plusSeconds(600), NOW.plusSeconds(700));
        Campaign live = campaign(7, NOW, NOW.plusSeconds(600));
        when(cache.getCampaignMetadata(eq(7L), any(), any())).thenReturn(Optional.empty(),
                Optional.of(future.cancel(NOW)), Optional.of(future), Optional.of(campaign(7, NOW.minusSeconds(600), NOW)),
                Optional.of(live), Optional.of(live));
        assertFailed(command, ACTIVITY_NOT_FOUND);
        assertFailed(command, ACTIVITY_CANCELED);
        assertTrue(assertFailed(command, ACTIVITY_NOT_STARTED).contains(future.startTime().toString()));
        assertFailed(command, ACTIVITY_ENDED);
        assertFailed(new SubmitPurchaseUseCase.Command("buyer", 7, "missing", null), SKU_NOT_IN_ACTIVITY);
        when(cache.getStockIndicator(eq(7L), eq("book"), any())).thenReturn(StockIndicator.SOLD_OUT);
        assertFailed(command, OUT_OF_STOCK);
        verifyNoInteractions(queue, tickets, quota);
        verify(rate, never()).checkRateLimitAndDedup(any(), anyLong(), eq(true), any());
        verify(rate, never()).acquireInFlightHold(any(), anyLong(), any());
    }

    @Test void reservationsAreIsolatedByCampaignAndMqFailureRollsBackOnlyItsTicket() {
        allowStock(7);
        allowStock(8);
        when(quota.reserveStock(7, "book", 44, "buyer", NOW)).thenReturn(new QuotaReservationPort.ReserveResult(true, 1));
        when(quota.reserveStock(8, "book", 44, "buyer", NOW)).thenReturn(new QuotaReservationPort.ReserveResult(true, 1));
        doThrow(new PurchaseQueuePort.PublishException(false, "broker unavailable")).when(queue)
                .publishOrderCreateSync(argThat(m -> m != null && m.campaignId() == 7));
        assertError(SYSTEM_BUSY, () -> submit.execute(command));
        assertEquals("44", submit.execute(new SubmitPurchaseUseCase.Command("buyer", 8, "book", null)).ticketId());
        verify(quota).rollbackReservation(7, "book", 44);
        verify(rate).releaseQueuedHold(key, 44);
        verify(tickets).delete(44);
        verify(quota, never()).rollbackReservation(eq(8L), any(), anyLong());
    }

    @Test void aStorageFaultDuringReserveReleasesTheProvisionalHold() {
        allowStock(7);
        when(quota.reserveStock(7, "book", 44, "buyer", NOW)).thenThrow(new IllegalStateException("offline"));
        assertError(SYSTEM_BUSY, () -> submit.execute(command));
        verify(rate).releaseQueuedHold(key, 44);
        verifyNoInteractions(queue);
    }

    @Test void coldMetadataFailureReturnsRetryableBusinessRejection() {
        when(cache.getCampaignMetadata(eq(7L), any(), any())).thenThrow(new IllegalStateException("offline"));
        assertError(SYSTEM_BUSY, () -> submit.execute(command));
        verifyNoInteractions(quota, queue);
    }

    private void allowStock(long campaignId) {
        Campaign live = campaign(campaignId, NOW, NOW.plusSeconds(100));
        when(cache.getCachedCampaignMetadata(eq(campaignId), any())).thenReturn(Optional.of(live));
        when(cache.getCampaignMetadata(eq(campaignId), any(), any())).thenReturn(Optional.of(live));
        when(cache.getStockIndicator(eq(campaignId), eq("book"), any())).thenReturn(StockIndicator.IN_STOCK);
        when(quota.getCurrentStock(campaignId, "book")).thenReturn(OptionalInt.of(2));
    }

    private String assertFailed(SubmitPurchaseUseCase.Command request, BusinessErrorCode error) {
        var result = submit.execute(request);
        var ticket = codec.verifyAndDecodeFailedTicket(result.ticketId()).orElseThrow();
        assertEquals(TicketStatus.FAILED, ticket.status());
        assertEquals(error, ticket.failCode());
        assertEquals("buyer", ticket.userId());
        assertFalse(ticket.failMessage().isBlank());
        return ticket.failMessage();
    }
}
