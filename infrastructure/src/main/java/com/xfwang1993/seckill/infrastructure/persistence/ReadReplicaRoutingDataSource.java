package com.xfwang1993.seckill.infrastructure.persistence;

import com.xfwang1993.seckill.application.port.ReadRoutingPort;
import org.springframework.jdbc.datasource.lookup.AbstractRoutingDataSource;

import javax.sql.DataSource;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * Primary/read-replica routing {@link DataSource} implementing {@link ReadRoutingPort} (T117, plan.md §关键依赖容错第 5 项).
 *
 * <p>Routes ONLY eligible C-end read-only queries wrapped in {@link #executeReadOnlyFallbackEligible} to the
 * read replica when {@code fallbackEnabled == true} AND a replica datasource is configured. All writes,
 * timeout verifications, ops queries, and strong-consistent ticket lookups always target {@code primary}.
 */
public final class ReadReplicaRoutingDataSource extends AbstractRoutingDataSource implements ReadRoutingPort {

    public static final String PRIMARY = "primary";
    public static final String REPLICA = "replica";

    private final AtomicBoolean fallbackEnabled;
    private final boolean replicaConfigured;
    private final ThreadLocal<Integer> readFallbackScopeDepth = new ThreadLocal<>();

    public ReadReplicaRoutingDataSource(DataSource primary, DataSource replicaOrNull, boolean initialFallbackEnabled) {
        Objects.requireNonNull(primary, "primary DataSource must not be null");
        this.fallbackEnabled = new AtomicBoolean(initialFallbackEnabled);
        this.replicaConfigured = (replicaOrNull != null && replicaOrNull != primary);

        Map<Object, Object> targets = new LinkedHashMap<>();
        targets.put(PRIMARY, primary);
        targets.put(REPLICA, replicaOrNull != null ? replicaOrNull : primary);
        setTargetDataSources(targets);
        setDefaultTargetDataSource(primary);
        afterPropertiesSet();
    }

    public void setReadReplicaFallbackEnabled(boolean enabled) {
        this.fallbackEnabled.set(enabled);
    }

    @Override
    public boolean isReadReplicaFallbackEnabled() {
        return this.fallbackEnabled.get();
    }

    public boolean isReplicaConfigured() {
        return replicaConfigured;
    }

    @Override
    public <T> T executeReadOnlyFallbackEligible(Supplier<T> action) {
        Integer prev = readFallbackScopeDepth.get();
        int next = (prev == null ? 0 : prev) + 1;
        readFallbackScopeDepth.set(next);
        try {
            return action.get();
        } finally {
            if (next <= 1) {
                readFallbackScopeDepth.remove();
            } else {
                readFallbackScopeDepth.set(next - 1);
            }
        }
    }

    @Override
    protected Object determineCurrentLookupKey() {
        Integer depth = readFallbackScopeDepth.get();
        if (replicaConfigured && fallbackEnabled.get() && depth != null && depth > 0) {
            return REPLICA;
        }
        return PRIMARY;
    }
}
