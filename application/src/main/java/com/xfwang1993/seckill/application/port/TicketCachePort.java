package com.xfwang1993.seckill.application.port;

import com.xfwang1993.seckill.domain.purchase.PurchaseTicketView;

import java.time.Duration;
import java.util.Optional;

/**
 * Hot Redis cache port storing ONLY winning tickets ({@code seckill:ticket:{ticketId}}, never cached in Caffeine L1).
 */
public interface TicketCachePort {

    void putQueued(PurchaseTicketView ticket, Duration ttl);

    void putTerminal(PurchaseTicketView ticket, Duration ttl);

    Optional<PurchaseTicketView> find(long ticketId);

    void delete(long ticketId);
}
