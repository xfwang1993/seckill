package com.xfwang1993.seckill.domain.purchase;

/**
 * Purchase ticket processing states (spec.md §6.2). Terminal states ({@code SUCCEEDED}, {@code FAILED}) are permanent.
 */
public enum TicketStatus {
    QUEUED,
    SUCCEEDED,
    FAILED
}
