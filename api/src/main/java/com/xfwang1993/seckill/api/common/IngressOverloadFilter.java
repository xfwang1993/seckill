package com.xfwang1993.seckill.api.common;

import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.MDC;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.MediaType;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * High-speed ingress overload protection filter (US13, T067, F10, C-11, NFR-7, AC-16).
 *
 * <p>Preserves local Cookie presence check ({@code UNAUTHENTICATED} -> 401) under normal load (BR-21),
 * while enforcing a pre-Auth local token bucket (default 5,200 QPS/node, dynamically tunable via Nacos)
 * and bounded in-flight concurrency Semaphores (submit &lt;= 600, total &lt;= 1,500) under 2x 100k overload
 * to protect the 50k external Auth ceiling. Emits pre-serialized static UTF-8 {@code byte[]} bodies bypassing Jackson.
 */
@Order(Ordered.HIGHEST_PRECEDENCE + 10)
public final class IngressOverloadFilter extends OncePerRequestFilter {

    private static final byte[] STATIC_SYSTEM_BUSY_BYTES =
            "{\"code\":\"SYSTEM_BUSY\",\"message\":\"活动太火爆，请稍后再试\",\"retryable\":true,\"traceId\":\"\"}"
                    .getBytes(StandardCharsets.UTF_8);

    private static final byte[] STATIC_TOO_MANY_REQUESTS_BYTES =
            "{\"code\":\"TOO_MANY_REQUESTS\",\"message\":\"请求过于频繁，请稍后再试\",\"retryable\":true,\"traceId\":\"\"}"
                    .getBytes(StandardCharsets.UTF_8);

    private static final byte[] STATIC_UNAUTHENTICATED_BYTES =
            "{\"code\":\"UNAUTHENTICATED\",\"message\":\"请先登录后再操作\",\"retryable\":false,\"traceId\":\"\"}"
                    .getBytes(StandardCharsets.UTF_8);

    private final boolean enabled;
    private final PurchaseMetricsPort metricsPort;
    private final AtomicBoolean backpressureCircuitOpen = new AtomicBoolean(false);
    private final Semaphore submitConcurrency;
    private final Semaphore totalConcurrency;

    private volatile double maxQpsPerNode;
    private volatile double burstCapacity;
    private double availableTokens;
    private long lastRefillNanos;

    public IngressOverloadFilter(
            boolean enabled,
            int maxQpsPerNode,
            int burstCapacity,
            int maxSubmitConcurrency,
            int maxTotalConcurrency,
            PurchaseMetricsPort metricsPort) {
        this.enabled = enabled;
        this.metricsPort = metricsPort;
        this.maxQpsPerNode = Math.max(1, maxQpsPerNode);
        this.burstCapacity = Math.max(1, burstCapacity);
        this.availableTokens = this.burstCapacity;
        this.lastRefillNanos = System.nanoTime();
        this.submitConcurrency = new Semaphore(Math.max(1, maxSubmitConcurrency));
        this.totalConcurrency = new Semaphore(Math.max(1, maxTotalConcurrency));
    }

    /**
     * Dynamically updates per-node QPS and burst capacity (e.g. from Nacos config refresh).
     */
    public synchronized void updateLimits(int newMaxQps, int newBurst) {
        this.maxQpsPerNode = Math.max(1, newMaxQps);
        this.burstCapacity = Math.max(1, newBurst);
        this.availableTokens = Math.min(this.availableTokens, this.burstCapacity);
    }

    /**
     * Opens/closes MySQL or MQ backpressure protection circuit on purchase submission ingress.
     */
    public void setBackpressureCircuitOpen(boolean open) {
        this.backpressureCircuitOpen.set(open);
    }

    public static byte[] staticSystemBusyBytes() {
        return STATIC_SYSTEM_BUSY_BYTES;
    }

    public static byte[] staticTooManyRequestsBytes() {
        return STATIC_TOO_MANY_REQUESTS_BYTES;
    }

    public static byte[] staticUnauthenticatedBytes() {
        return STATIC_UNAUTHENTICATED_BYTES;
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        if (!enabled) {
            return true;
        }
        String uri = request.getRequestURI();
        return uri == null
                || uri.startsWith("/actuator")
                || uri.startsWith("/api/v1/ops")
                || uri.startsWith("/api/v1/internal/");
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain filterChain)
            throws ServletException, IOException {
        boolean isPurchaseSubmit = "POST".equalsIgnoreCase(request.getMethod())
                && request.getRequestURI() != null
                && request.getRequestURI().endsWith("/purchases");

        // BR-21 local Cookie presence check before overload shedding on purchase submit (0 remote cost).
        if (isPurchaseSubmit) {
            String cookie = request.getHeader("Cookie");
            if (cookie == null || cookie.isBlank()) {
                if (metricsPort != null) {
                    metricsPort.recordPurchaseRequest("rejected", "UNAUTHENTICATED");
                }
                writeStaticJson(response, HttpServletResponse.SC_UNAUTHORIZED, STATIC_UNAUTHENTICATED_BYTES);
                return;
            }
            if (backpressureCircuitOpen.get()) {
                recordOverloadBusy();
                writeStaticJson(response, HttpServletResponse.SC_SERVICE_UNAVAILABLE, STATIC_SYSTEM_BUSY_BYTES);
                return;
            }
        }

        if (!tryAcquireToken()) {
            recordOverloadBusy();
            writeStaticJson(response, HttpServletResponse.SC_SERVICE_UNAVAILABLE, STATIC_SYSTEM_BUSY_BYTES);
            return;
        }

        if (!totalConcurrency.tryAcquire()) {
            recordOverloadBusy();
            writeStaticJson(response, HttpServletResponse.SC_SERVICE_UNAVAILABLE, STATIC_SYSTEM_BUSY_BYTES);
            return;
        }
        boolean acquiredSubmit = false;
        try {
            if (isPurchaseSubmit) {
                if (!submitConcurrency.tryAcquire()) {
                    recordOverloadBusy();
                    writeStaticJson(response, HttpServletResponse.SC_SERVICE_UNAVAILABLE, STATIC_SYSTEM_BUSY_BYTES);
                    return;
                }
                acquiredSubmit = true;
            }
            filterChain.doFilter(request, response);
        } finally {
            if (acquiredSubmit) {
                submitConcurrency.release();
            }
            totalConcurrency.release();
        }
    }

    private synchronized boolean tryAcquireToken() {
        long now = System.nanoTime();
        double elapsedSec = (now - lastRefillNanos) / 1_000_000_000.0;
        if (elapsedSec > 0.0) {
            availableTokens = Math.min(burstCapacity, availableTokens + elapsedSec * maxQpsPerNode);
            lastRefillNanos = now;
        }
        if (availableTokens >= 1.0) {
            availableTokens -= 1.0;
            return true;
        }
        return false;
    }

    private void recordOverloadBusy() {
        if (metricsPort != null) {
            metricsPort.recordPurchaseRequest("rejected", "SYSTEM_BUSY");
        }
    }

    static void writeStaticJson(HttpServletResponse response, int status, byte[] body) throws IOException {
        response.setStatus(status);
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        response.setCharacterEncoding(StandardCharsets.UTF_8.name());
        String traceId = MDC.get(MdcTraceFilter.MDC_TRACE_ID);
        if (traceId == null || traceId.isEmpty()) {
            response.setContentLength(body.length);
            response.getOutputStream().write(body);
            return;
        }
        // The last two bytes close the empty traceId string and the object. The filter limits IDs to ASCII.
        byte[] trace = traceId.getBytes(StandardCharsets.US_ASCII);
        response.setContentLength(body.length + trace.length);
        var output = response.getOutputStream();
        output.write(body, 0, body.length - 2);
        output.write(trace);
        output.write(body, body.length - 2, 2);
    }
}
