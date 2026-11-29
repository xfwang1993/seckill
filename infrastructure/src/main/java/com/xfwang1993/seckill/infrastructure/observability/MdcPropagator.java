package com.xfwang1993.seckill.infrastructure.observability;

import org.slf4j.MDC;

import java.util.Map;
import java.util.UUID;

/**
 * SLF4J MDC context propagation helper for async consumers and scheduled jobs (docs/implementation-standards.md §3).
 */
public final class MdcPropagator {

    public static final String TRACE_ID = "traceId";
    public static final String SPAN_ID = "spanId";

    private MdcPropagator() {
    }

    public static Runnable wrap(Runnable task) {
        Map<String, String> captured = MDC.getCopyOfContextMap();
        return () -> {
            Map<String, String> previous = MDC.getCopyOfContextMap();
            try {
                if (captured != null) {
                    MDC.setContextMap(captured);
                } else {
                    MDC.clear();
                }
                task.run();
            } finally {
                if (previous != null) {
                    MDC.setContextMap(previous);
                } else {
                    MDC.clear();
                }
            }
        };
    }

    public static void runWithTrace(String traceId, Runnable action) {
        Map<String, String> previous = MDC.getCopyOfContextMap();
        try {
            MDC.put(TRACE_ID, (traceId != null && !traceId.isBlank()) ? traceId : newId());
            MDC.put(SPAN_ID, newId().substring(0, 16));
            action.run();
        } finally {
            if (previous != null) {
                MDC.setContextMap(previous);
            } else {
                MDC.clear();
            }
        }
    }

    public static String currentOrNewTraceId() {
        String existing = MDC.get(TRACE_ID);
        return (existing != null && !existing.isBlank()) ? existing : newId();
    }

    public static String newId() {
        return UUID.randomUUID().toString().replace("-", "");
    }
}
