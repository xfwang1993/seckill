package com.xfwang1993.seckill.application.port;

import java.util.function.Supplier;

/**
 * Pure-Java port scoping eligible C-end read-only queries (campaign browsing, order list/detail)
 * to the read replica when the primary-DB fallback switch is enabled (T117, plan.md §关键依赖容错第 5 项).
 *
 * <p>All writes, timeout verifications, purchase submissions, ops inventory queries, and strong-consistent
 * ticket healing queries MUST NOT use this port and remain strictly pinned to the authoritative primary DB.
 */
public interface ReadRoutingPort {

    ReadRoutingPort DIRECT = Supplier::get;

    <T> T executeReadOnlyFallbackEligible(Supplier<T> action);

    default boolean isReadReplicaFallbackEnabled() {
        return false;
    }
}
