package com.xfwang1993.seckill;

import com.xfwang1993.seckill.infrastructure.observability.MdcBatchSupport;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Verifies real Logback SLF4J MDC batch context lifecycle and thread-reuse isolation (T122).
 */
class Wave5BootstrapMdcTest {

    @Test
    void mdcBatchSupportPropagatesIntoReusedPoolThreadsAndClearsWithoutBleed() throws Exception {
        MDC.clear();
        try (ExecutorService singleWorker = Executors.newSingleThreadExecutor()) {
            AtomicReference<String> batch1Id = new AtomicReference<>();
            AtomicReference<String> worker1Id = new AtomicReference<>();
            AtomicReference<String> workerAfter1 = new AtomicReference<>();

            MdcBatchSupport.runInBatch("timeout-verify", () -> {
                batch1Id.set(MDC.get(MdcBatchSupport.MDC_TRACE_ID));
                java.util.concurrent.CompletableFuture.runAsync(MdcBatchSupport.wrap(() -> {
                    worker1Id.set(MDC.get(MdcBatchSupport.MDC_TRACE_ID));
                }), singleWorker).join();
            });
            singleWorker.submit(() -> workerAfter1.set(MDC.get(MdcBatchSupport.MDC_TRACE_ID))).get();

            assertNotNull(batch1Id.get());
            assertTrue(batch1Id.get().startsWith("timeout-verify-"));
            assertEquals(batch1Id.get(), worker1Id.get());
            assertNull(workerAfter1.get(), "Reused worker thread must not retain previous batch MDC");
            assertNull(MDC.get(MdcBatchSupport.MDC_TRACE_ID), "Caller thread MDC must be cleared after batch");
        }
    }
}
