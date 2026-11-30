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
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * High-speed ingress overload protection filter (US13, T067, T104, T105, T114, F10, C-11, NFR-7, AC-16).
 *
 * <p>Preserves local Cookie presence and BR-21 local parameter checks under normal/backpressure load,
 * while enforcing a pre-Auth local token bucket (default 5,200 QPS/node, dynamically tunable via Nacos)
 * and bounded in-flight concurrency Semaphores (submit &lt;= 600, total &lt;= 1,500) under 2x 100k overload
 * to protect the 50k external Auth ceiling. Emits pre-serialized static UTF-8 {@code byte[]} bodies bypassing Jackson.
 */
@Order(Ordered.HIGHEST_PRECEDENCE + 10)
public final class IngressOverloadFilter extends OncePerRequestFilter {

    private static final Pattern PURCHASE_SUBMIT_PATH = Pattern.compile("^/api/v1/campaigns/([^/]+)/purchases$");
    private static final int MAX_BACKPRESSURE_BODY_BYTES = 4096;
    private static final ObjectMapper BODY_MAPPER = new ObjectMapper();

    private static final byte[] STATIC_SYSTEM_BUSY_BYTES =
            "{\"code\":\"SYSTEM_BUSY\",\"message\":\"活动太火爆了，请稍后再试\",\"retryable\":true,\"traceId\":\"\"}"
                    .getBytes(StandardCharsets.UTF_8);

    private static final byte[] STATIC_TOO_MANY_REQUESTS_BYTES =
            "{\"code\":\"TOO_MANY_REQUESTS\",\"message\":\"操作太频繁了，请稍后再试\",\"retryable\":true,\"traceId\":\"\"}"
                    .getBytes(StandardCharsets.UTF_8);

    private static final byte[] STATIC_UNAUTHENTICATED_BYTES =
            "{\"code\":\"UNAUTHENTICATED\",\"message\":\"请先登录后再参与抢购\",\"retryable\":false,\"traceId\":\"\"}"
                    .getBytes(StandardCharsets.UTF_8);

    private static final byte[] STATIC_INVALID_PARAMETER_BYTES =
            "{\"code\":\"INVALID_PARAMETER\",\"message\":\"请求参数有误，请检查后重试\",\"retryable\":false,\"traceId\":\"\"}"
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

    public boolean isBackpressureCircuitOpen() {
        return backpressureCircuitOpen.get();
    }

    /** Returns true when ingress is currently saturated or backpressured (used by Auth retry suppression, T116). */
    public boolean isOverloaded() {
        return backpressureCircuitOpen.get()
                || submitConcurrency.availablePermits() == 0
                || totalConcurrency.availablePermits() == 0;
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

    public static boolean isPurchaseSubmitRoute(HttpServletRequest request) {
        return request != null
                && "POST".equalsIgnoreCase(request.getMethod())
                && request.getRequestURI() != null
                && PURCHASE_SUBMIT_PATH.matcher(request.getRequestURI()).matches();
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
        String uri = request.getRequestURI();
        Matcher submitMatcher = ("POST".equalsIgnoreCase(request.getMethod()) && uri != null)
                ? PURCHASE_SUBMIT_PATH.matcher(uri)
                : null;
        boolean isPurchaseSubmit = submitMatcher != null && submitMatcher.matches();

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
                handleBackpressureSubmit(request, response, submitMatcher.group(1));
                return;
            }
        }

        if (!tryAcquireToken()) {
            if (isPurchaseSubmit) {
                recordOverloadBusy();
            }
            writeStaticJson(response, HttpServletResponse.SC_SERVICE_UNAVAILABLE, STATIC_SYSTEM_BUSY_BYTES);
            return;
        }

        if (!totalConcurrency.tryAcquire()) {
            if (isPurchaseSubmit) {
                recordOverloadBusy();
            }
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

    /**
     * Under nominal load with dependency backpressure open, enforce BR-21 local parameter validation
     * before returning {@code 503 SYSTEM_BUSY}, and record SKU-scoped local fault rejection evidence (T104, T105).
     */
    private void handleBackpressureSubmit(HttpServletRequest request, HttpServletResponse response, String rawCampaignId)
            throws IOException {
        long campaignId = parsePositiveLong(rawCampaignId);
        if (campaignId <= 0) {
            if (metricsPort != null) {
                metricsPort.recordPurchaseRequest("rejected", "INVALID_PARAMETER");
            }
            writeStaticJson(response, HttpServletResponse.SC_BAD_REQUEST, STATIC_INVALID_PARAMETER_BYTES);
            return;
        }

        String skuId = "";
        byte[] rawBody = readBoundedBody(request);
        if (rawBody.length > 0) {
            String extracted = extractValidSkuId(rawBody);
            if (extracted == null) {
                if (metricsPort != null) {
                    metricsPort.recordPurchaseRequest("rejected", "INVALID_PARAMETER");
                }
                writeStaticJson(response, HttpServletResponse.SC_BAD_REQUEST, STATIC_INVALID_PARAMETER_BYTES);
                return;
            }
            skuId = extracted;
        } else if (request.getContentType() != null && !request.getContentType().isBlank()) {
            // Explicit content-type with empty payload violates required request body (BR-21).
            if (metricsPort != null) {
                metricsPort.recordPurchaseRequest("rejected", "INVALID_PARAMETER");
            }
            writeStaticJson(response, HttpServletResponse.SC_BAD_REQUEST, STATIC_INVALID_PARAMETER_BYTES);
            return;
        }

        if (metricsPort != null) {
            metricsPort.recordLocalFaultRejection(campaignId, skuId, Instant.now());
            metricsPort.recordPurchaseRequest("rejected", "SYSTEM_BUSY");
        }
        writeStaticJson(response, HttpServletResponse.SC_SERVICE_UNAVAILABLE, STATIC_SYSTEM_BUSY_BYTES);
    }

    private static byte[] readBoundedBody(HttpServletRequest request) throws IOException {
        InputStream in = request.getInputStream();
        if (in == null) {
            return new byte[0];
        }
        return in.readNBytes(MAX_BACKPRESSURE_BODY_BYTES);
    }

    private static String extractValidSkuId(byte[] rawBody) {
        try {
            JsonNode root = BODY_MAPPER.readTree(rawBody);
            if (root == null || !root.isObject()) {
                return null;
            }
            JsonNode skuNode = root.get("skuId");
            if (skuNode == null || !skuNode.isTextual()) {
                return null;
            }
            String skuId = skuNode.asText().trim();
            if (skuId.isEmpty() || skuId.length() > 64) {
                return null;
            }
            return skuId;
        } catch (RuntimeException ex) {
            return null;
        }
    }

    private static long parsePositiveLong(String raw) {
        if (raw == null || raw.isEmpty() || raw.length() > 19) {
            return -1L;
        }
        for (int i = 0; i < raw.length(); i++) {
            char c = raw.charAt(i);
            if (c < '0' || c > '9') {
                return -1L;
            }
        }
        try {
            long value = Long.parseLong(raw);
            return value > 0 ? value : -1L;
        } catch (NumberFormatException ex) {
            return -1L;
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
