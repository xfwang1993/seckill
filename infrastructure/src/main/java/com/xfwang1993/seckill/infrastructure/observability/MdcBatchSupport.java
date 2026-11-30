package com.xfwang1993.seckill.infrastructure.observability;

import com.xfwang1993.seckill.application.port.TaskContextPropagator;
import org.slf4j.MDC;

import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * Unified SLF4J MDC batch trace context helper for scheduled jobs and virtual-thread worker pools (T122).
 * Always restores/clears thread-local MDC in {@code finally} so reused threads never leak trace context across batches.
 */
public final class MdcBatchSupport {

    public static final String MDC_TRACE_ID = "traceId";
    public static final String MDC_SPAN_ID = "spanId";

    private static final TaskContextPropagator PROPAGATOR = new TaskContextPropagator() {
        @Override
        public Runnable wrap(Runnable task) {
            return MdcBatchSupport.wrap(task);
        }

        @Override
        public <T> Supplier<T> wrap(Supplier<T> task) {
            return MdcBatchSupport.wrap(task);
        }
    };

    private MdcBatchSupport() {
    }

    public static TaskContextPropagator propagator() {
        return PROPAGATOR;
    }

    public static void runInBatch(String batchPrefix, Runnable work) {
        callInBatch(batchPrefix, () -> {
            work.run();
            return null;
        });
    }

    public static <T> T callInBatch(String batchPrefix, Supplier<T> work) {
        Map<String, String> previous = MDC.getCopyOfContextMap();
        MDC.put(MDC_TRACE_ID, batchPrefix + "-" + randomHex16());
        MDC.put(MDC_SPAN_ID, randomHex16());
        try {
            return work.get();
        } finally {
            restore(previous);
        }
    }

    public static Runnable wrap(Runnable task) {
        Map<String, String> captured = MDC.getCopyOfContextMap();
        return () -> {
            Map<String, String> previous = MDC.getCopyOfContextMap();
            apply(captured);
            try {
                task.run();
            } finally {
                restore(previous);
            }
        };
    }

    public static <T> Supplier<T> wrap(Supplier<T> task) {
        Map<String, String> captured = MDC.getCopyOfContextMap();
        return () -> {
            Map<String, String> previous = MDC.getCopyOfContextMap();
            apply(captured);
            try {
                return task.get();
            } finally {
                restore(previous);
            }
        };
    }

    private static void apply(Map<String, String> captured) {
        if (captured == null || captured.isEmpty()) {
            MDC.clear();
        } else {
            MDC.setContextMap(captured);
        }
    }

    private static void restore(Map<String, String> previous) {
        if (previous == null || previous.isEmpty()) {
            MDC.clear();
        } else {
            MDC.setContextMap(previous);
        }
    }

    private static String randomHex16() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 16);
    }
}
