package com.xfwang1993.seckill.domain.shared;

/**
 * Time-sorted positive 64-bit identifier generator (TSID/Snowflake) used for campaigns, orders,
 * winning tickets, refunds, audit events, and reconciliation diffs.
 */
public interface IdGenerator {

    long nextId();
}
