package com.xfwang1993.seckill.infrastructure.rpc;

import com.xfwang1993.seckill.application.port.AuthPort;
import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.AuthServiceGrpc;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.VerifyCookieRequest;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.VerifyCookieResponse;
import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadFullException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

/**
 * gRPC adapter invoking {@code AuthService.VerifyCookie} with 50ms deadline, Resilience4j CircuitBreaker + Bulkhead,
 * jittered single-place retry on transient {@code UNAVAILABLE} (suppressed when ingress is overloaded, T116),
 * and Fail-Closed {@code SYSTEM_BUSY} mapping (T015, F5, F13).
 */
public final class GrpcAuthAdapter implements AuthPort {

    private final List<AuthServiceGrpc.AuthServiceBlockingStub> stubs;
    private final AtomicInteger roundRobin = new AtomicInteger(0);
    private final long deadlineMillis;
    private final CircuitBreaker circuitBreaker;
    private final Bulkhead bulkhead;
    private final PurchaseMetricsPort metricsPort;
    private final BooleanSupplier overloadedSupplier;

    public GrpcAuthAdapter(
            List<ManagedChannel> channels,
            long deadlineMillis,
            CircuitBreaker circuitBreaker,
            Bulkhead bulkhead,
            PurchaseMetricsPort metricsPort) {
        this(channels, deadlineMillis, circuitBreaker, bulkhead, metricsPort, () -> false);
    }

    public GrpcAuthAdapter(
            List<ManagedChannel> channels,
            long deadlineMillis,
            CircuitBreaker circuitBreaker,
            Bulkhead bulkhead,
            PurchaseMetricsPort metricsPort,
            BooleanSupplier overloadedSupplier) {
        if (channels == null || channels.isEmpty()) {
            throw new IllegalArgumentException("channels must not be empty");
        }
        this.stubs = channels.stream().map(AuthServiceGrpc::newBlockingStub).toList();
        this.deadlineMillis = deadlineMillis;
        this.circuitBreaker = Objects.requireNonNull(circuitBreaker);
        this.bulkhead = Objects.requireNonNull(bulkhead);
        this.metricsPort = Objects.requireNonNull(metricsPort);
        this.overloadedSupplier = overloadedSupplier == null ? () -> false : overloadedSupplier;
    }

    public CircuitBreaker circuitBreaker() {
        return circuitBreaker;
    }

    public Bulkhead bulkhead() {
        return bulkhead;
    }

    @Override
    public AuthResult verifyCookie(String cookieHeader) {
        if (cookieHeader == null || cookieHeader.isBlank()) {
            return AuthResult.rejected("EMPTY_COOKIE");
        }
        long startNanos = System.nanoTime();
        String statusTag = "unavailable";
        try {
            VerifyCookieResponse response = Bulkhead.decorateSupplier(
                    bulkhead,
                    CircuitBreaker.decorateSupplier(circuitBreaker, () -> callWithBudgetRetry(cookieHeader))
            ).get();
            statusTag = "ok";
            return response.getValid()
                    ? AuthResult.authenticated(response.getUserId())
                    : AuthResult.rejected(response.getRejectReason());
        } catch (CallNotPermittedException | BulkheadFullException ex) {
            statusTag = "circuit_open";
            throw new DomainException(BusinessErrorCode.SYSTEM_BUSY, BusinessErrorCode.SYSTEM_BUSY.defaultMessage(), ex);
        } catch (StatusRuntimeException ex) {
            statusTag = ex.getStatus().getCode() == Status.Code.DEADLINE_EXCEEDED ? "timeout" : "unavailable";
            throw new DomainException(BusinessErrorCode.SYSTEM_BUSY, BusinessErrorCode.SYSTEM_BUSY.defaultMessage(), ex);
        } finally {
            metricsPort.recordRpcDuration("auth", "VerifyCookie", statusTag, Duration.ofNanos(System.nanoTime() - startNanos));
        }
    }

    private VerifyCookieResponse callWithBudgetRetry(String cookieHeader) {
        long deadlineAtNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(deadlineMillis);
        VerifyCookieRequest req = VerifyCookieRequest.newBuilder().setCookieHeader(cookieHeader).build();
        try {
            return nextStub().withDeadlineAfter(deadlineMillis, TimeUnit.MILLISECONDS).verifyCookie(req);
        } catch (StatusRuntimeException ex) {
            // T116: Suppress retry completely under overload so we never amplify traffic to external Auth.
            if (ex.getStatus().getCode() == Status.Code.UNAVAILABLE && !overloadedSupplier.getAsBoolean()) {
                long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadlineAtNanos - System.nanoTime());
                if (remainingMs > 15) {
                    long jitterMs = ThreadLocalRandom.current().nextLong(1, 6);
                    try {
                        Thread.sleep(jitterMs);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw ex;
                    }
                    long afterJitterMs = TimeUnit.NANOSECONDS.toMillis(deadlineAtNanos - System.nanoTime());
                    if (afterJitterMs > 10) {
                        return nextStub().withDeadlineAfter(afterJitterMs, TimeUnit.MILLISECONDS).verifyCookie(req);
                    }
                }
            }
            throw ex;
        }
    }

    private AuthServiceGrpc.AuthServiceBlockingStub nextStub() {
        int idx = Math.floorMod(roundRobin.getAndIncrement(), stubs.size());
        return stubs.get(idx);
    }
}
