package com.xfwang1993.seckill.application.port;

import java.util.function.Supplier;

/**
 * Pure-Java port for propagating caller batch/trace context (e.g., SLF4J MDC) across virtual/worker threads
 * without coupling {@code application} to any logging framework (T122).
 */
public interface TaskContextPropagator {

    TaskContextPropagator NOOP = new TaskContextPropagator() {
    };

    default Runnable wrap(Runnable task) {
        return task;
    }

    default <T> Supplier<T> wrap(Supplier<T> task) {
        return task;
    }
}
