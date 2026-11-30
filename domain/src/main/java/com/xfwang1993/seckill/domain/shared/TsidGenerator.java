package com.xfwang1993.seckill.domain.shared;

import java.time.Clock;
import java.util.Objects;

/**
 * Pure-Java thread-safe monotonic 64-bit positive TSID generator (41-bit ms timestamp since 2024-01-01 UTC,
 * 10-bit nodeId [0..1023], 12-bit per-ms sequence [0..4095]).
 */
public final class TsidGenerator implements IdGenerator {

    private static final long CUSTOM_EPOCH_MILLIS = 1704067200000L; // 2024-01-01T00:00:00Z
    private static final long NODE_ID_BITS = 10L;
    private static final long SEQUENCE_BITS = 12L;
    private static final long MAX_NODE_ID = (1L << NODE_ID_BITS) - 1L;
    private static final long MAX_SEQUENCE = (1L << SEQUENCE_BITS) - 1L;

    private final long nodeId;
    private final Clock clock;
    private long lastTimestamp = -1L;
    private long sequence = 0L;

    public TsidGenerator(long nodeId, Clock clock) {
        if (nodeId < 0 || nodeId > MAX_NODE_ID) {
            throw new IllegalArgumentException("nodeId must be in range [0, " + MAX_NODE_ID + "]");
        }
        this.nodeId = nodeId;
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    @Override
    public synchronized long nextId() {
        long now = currentMillis();
        if (now < lastTimestamp) {
            // Preserve monotonicity on minor NTP step-back.
            now = lastTimestamp;
        }
        if (now == lastTimestamp) {
            sequence = (sequence + 1L) & MAX_SEQUENCE;
            if (sequence == 0L) {
                now = waitNextMillis(lastTimestamp);
            }
        } else {
            sequence = 0L;
        }
        lastTimestamp = now;
        long elapsed = Math.max(1L, now - CUSTOM_EPOCH_MILLIS);
        return (elapsed << (NODE_ID_BITS + SEQUENCE_BITS))
                | (nodeId << SEQUENCE_BITS)
                | sequence;
    }

    private long currentMillis() {
        return clock.millis();
    }

    private long waitNextMillis(long previousTimestamp) {
        long now = currentMillis();
        while (now <= previousTimestamp) {
            now = Math.max(currentMillis(), previousTimestamp + 1L);
        }
        return now;
    }
}
