package com.xfwang1993.seckill.infrastructure.rpc;

import com.xfwang1993.seckill.application.port.PaymentGatewayPort;
import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.CreatePaymentRequest;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.CreatePaymentResponse;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.PaymentReconciliationItem;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.PaymentServiceGrpc;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.QueryPaymentReconciliationRequest;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.QueryPaymentReconciliationResponse;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.QueryPaymentStatusRequest;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.QueryPaymentStatusResponse;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.RefundRequest;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.RefundResponse;
import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadFullException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * gRPC adapter for {@code PaymentService} with 3 independent circuit breakers (create / query / refund)
 * and Resilience4j Bulkhead isolation (T015, F5).
 */
public final class GrpcPaymentAdapter implements PaymentGatewayPort {

    private final List<PaymentServiceGrpc.PaymentServiceBlockingStub> stubs;
    private final AtomicInteger roundRobin = new AtomicInteger(0);
    private final long createDeadlineMs;
    private final long queryDeadlineMs;
    private final long refundDeadlineMs;
    private final long reconcileDeadlineMs;
    private final CircuitBreaker createCircuitBreaker;
    private final CircuitBreaker queryCircuitBreaker;
    private final CircuitBreaker refundCircuitBreaker;
    private final Bulkhead bulkhead;
    private final PurchaseMetricsPort metricsPort;

    public GrpcPaymentAdapter(
            List<ManagedChannel> channels,
            long createDeadlineMs,
            long queryDeadlineMs,
            long refundDeadlineMs,
            long reconcileDeadlineMs,
            CircuitBreaker createCircuitBreaker,
            CircuitBreaker queryCircuitBreaker,
            CircuitBreaker refundCircuitBreaker,
            Bulkhead bulkhead,
            PurchaseMetricsPort metricsPort) {
        if (channels == null || channels.isEmpty()) {
            throw new IllegalArgumentException("channels must not be empty");
        }
        this.stubs = channels.stream().map(PaymentServiceGrpc::newBlockingStub).toList();
        this.createDeadlineMs = createDeadlineMs;
        this.queryDeadlineMs = queryDeadlineMs;
        this.refundDeadlineMs = refundDeadlineMs;
        this.reconcileDeadlineMs = reconcileDeadlineMs;
        this.createCircuitBreaker = Objects.requireNonNull(createCircuitBreaker);
        this.queryCircuitBreaker = Objects.requireNonNull(queryCircuitBreaker);
        this.refundCircuitBreaker = Objects.requireNonNull(refundCircuitBreaker);
        this.bulkhead = Objects.requireNonNull(bulkhead);
        this.metricsPort = Objects.requireNonNull(metricsPort);
    }

    @Override
    public CreatePaymentResult createPayment(long orderId, String userId, String skuId, int quantity) {
        long startNanos = System.nanoTime();
        String statusTag = "unavailable";
        try {
            CreatePaymentRequest req = CreatePaymentRequest.newBuilder()
                    .setIdempotencyKey(Long.toString(orderId))
                    .setUserId(userId)
                    .setSkuId(skuId)
                    .setQuantity(quantity)
                    .build();
            CreatePaymentResponse resp = Bulkhead.decorateSupplier(
                    bulkhead,
                    CircuitBreaker.decorateSupplier(createCircuitBreaker, () ->
                            nextStub().withDeadlineAfter(createDeadlineMs, TimeUnit.MILLISECONDS).createPayment(req))
            ).get();
            statusTag = "ok";
            return new CreatePaymentResult(
                    resp.getPaymentId(),
                    Instant.ofEpochMilli(resp.getCreatedAtEpochMs()),
                    resp.getAlreadyExisted()
            );
        } catch (CallNotPermittedException | BulkheadFullException ex) {
            statusTag = "circuit_open";
            throw new DomainException(BusinessErrorCode.PAYMENT_UNAVAILABLE, "支付建单熔断", ex);
        } catch (StatusRuntimeException ex) {
            statusTag = ex.getStatus().getCode() == Status.Code.DEADLINE_EXCEEDED ? "timeout" : "unavailable";
            throw new DomainException(BusinessErrorCode.PAYMENT_UNAVAILABLE, "支付建单失败", ex);
        } finally {
            metricsPort.recordRpcDuration("payment", "CreatePayment", statusTag, Duration.ofNanos(System.nanoTime() - startNanos));
        }
    }

    @Override
    public PaymentStatusSnapshot queryPaymentStatus(String paymentId) {
        long startNanos = System.nanoTime();
        String statusTag = "unavailable";
        try {
            QueryPaymentStatusRequest req = QueryPaymentStatusRequest.newBuilder().setPaymentId(paymentId).build();
            QueryPaymentStatusResponse resp = Bulkhead.decorateSupplier(
                    bulkhead,
                    CircuitBreaker.decorateSupplier(queryCircuitBreaker, () ->
                            nextStub().withDeadlineAfter(queryDeadlineMs, TimeUnit.MILLISECONDS).queryPaymentStatus(req))
            ).get();
            statusTag = "ok";
            return new PaymentStatusSnapshot(
                    resp.getPaymentId(),
                    resp.getOrderId().isBlank() ? 0L : Long.parseLong(resp.getOrderId()),
                    mapPaymentStatus(resp.getStatus()),
                    resp.getPaidAtEpochMs() > 0 ? Instant.ofEpochMilli(resp.getPaidAtEpochMs()) : null,
                    resp.getPaidAmount().isBlank() ? null : new BigDecimal(resp.getPaidAmount())
            );
        } catch (CallNotPermittedException | BulkheadFullException ex) {
            statusTag = "circuit_open";
            throw new DomainException(BusinessErrorCode.PAYMENT_UNAVAILABLE, "支付状态查询熔断", ex);
        } catch (StatusRuntimeException ex) {
            statusTag = ex.getStatus().getCode() == Status.Code.DEADLINE_EXCEEDED ? "timeout" : "unavailable";
            throw new DomainException(BusinessErrorCode.PAYMENT_UNAVAILABLE, "支付状态查询失败", ex);
        } finally {
            metricsPort.recordRpcDuration("payment", "QueryPaymentStatus", statusTag, Duration.ofNanos(System.nanoTime() - startNanos));
        }
    }

    @Override
    public RefundGatewayResult refund(String paymentId, long orderId, String reason) {
        long startNanos = System.nanoTime();
        String statusTag = "unavailable";
        try {
            RefundRequest req = RefundRequest.newBuilder()
                    .setPaymentId(paymentId)
                    .setOrderId(Long.toString(orderId))
                    .setReason(reason)
                    .build();
            RefundResponse resp = Bulkhead.decorateSupplier(
                    bulkhead,
                    CircuitBreaker.decorateSupplier(refundCircuitBreaker, () ->
                            nextStub().withDeadlineAfter(refundDeadlineMs, TimeUnit.MILLISECONDS).refund(req))
            ).get();
            RemoteRefundStatus mapped = mapRefundStatus(resp.getStatus());
            statusTag = mapped == RemoteRefundStatus.REFUNDED ? "ok" : "business_error";
            return new RefundGatewayResult(resp.getPaymentId(), resp.getExternalRefundId(), mapped, resp.getFailReason());
        } catch (CallNotPermittedException | BulkheadFullException ex) {
            statusTag = "circuit_open";
            throw new DomainException(BusinessErrorCode.PAYMENT_UNAVAILABLE, "退款服务熔断", ex);
        } catch (StatusRuntimeException ex) {
            statusTag = ex.getStatus().getCode() == Status.Code.DEADLINE_EXCEEDED ? "timeout" : "unavailable";
            throw new DomainException(BusinessErrorCode.PAYMENT_UNAVAILABLE, "退款调用失败", ex);
        } finally {
            metricsPort.recordRpcDuration("payment", "Refund", statusTag, Duration.ofNanos(System.nanoTime() - startNanos));
        }
    }

    @Override
    public List<PaymentReconciliationRecord> queryPaymentReconciliationRecords(Instant start, Instant end) {
        long startNanos = System.nanoTime();
        String statusTag = "unavailable";
        try {
            List<PaymentReconciliationRecord> all = new ArrayList<>();
            String pageToken = "";
            do {
                QueryPaymentReconciliationRequest req = QueryPaymentReconciliationRequest.newBuilder()
                        .setStartEpochMs(start == null ? 0L : start.toEpochMilli())
                        .setEndEpochMs(end == null ? Long.MAX_VALUE : end.toEpochMilli())
                        .setPageToken(pageToken)
                        .setPageSize(500)
                        .build();
                QueryPaymentReconciliationResponse resp = nextStub()
                        .withDeadlineAfter(reconcileDeadlineMs, TimeUnit.MILLISECONDS)
                        .queryPaymentReconciliationRecords(req);
                for (PaymentReconciliationItem item : resp.getItemsList()) {
                    all.add(new PaymentReconciliationRecord(
                            item.getPaymentId(),
                            item.getOrderId().isBlank() ? 0L : Long.parseLong(item.getOrderId()),
                            mapPaymentStatus(item.getPaymentStatus()),
                            item.getRefundStatusValue() == 0 ? null : mapRefundStatus(item.getRefundStatus()),
                            item.getPaidAtEpochMs() > 0 ? Instant.ofEpochMilli(item.getPaidAtEpochMs()) : null,
                            item.getPaidAmount().isBlank() ? null : new BigDecimal(item.getPaidAmount())
                    ));
                }
                pageToken = resp.getNextPageToken();
            } while (pageToken != null && !pageToken.isBlank());
            statusTag = "ok";
            return all;
        } catch (StatusRuntimeException ex) {
            statusTag = ex.getStatus().getCode() == Status.Code.DEADLINE_EXCEEDED ? "timeout" : "unavailable";
            throw new DomainException(BusinessErrorCode.PAYMENT_UNAVAILABLE, "支付对账账单拉取失败", ex);
        } finally {
            metricsPort.recordRpcDuration("payment", "QueryPaymentReconciliationRecords", statusTag, Duration.ofNanos(System.nanoTime() - startNanos));
        }
    }

    private PaymentServiceGrpc.PaymentServiceBlockingStub nextStub() {
        return stubs.get(Math.floorMod(roundRobin.getAndIncrement(), stubs.size()));
    }

    private static RemotePaymentStatus mapPaymentStatus(com.xfwang1993.seckill.infrastructure.rpc.proto.v1.RemotePaymentStatus s) {
        return switch (s) {
            case REMOTE_PAYMENT_STATUS_PAID -> RemotePaymentStatus.PAID;
            case REMOTE_PAYMENT_STATUS_FAILED -> RemotePaymentStatus.FAILED;
            case REMOTE_PAYMENT_STATUS_CLOSED -> RemotePaymentStatus.CLOSED;
            case REMOTE_PAYMENT_STATUS_NOT_FOUND -> RemotePaymentStatus.NOT_FOUND;
            default -> RemotePaymentStatus.UNPAID;
        };
    }

    private static RemoteRefundStatus mapRefundStatus(com.xfwang1993.seckill.infrastructure.rpc.proto.v1.RemoteRefundStatus s) {
        return switch (s) {
            case REMOTE_REFUND_STATUS_REFUNDED -> RemoteRefundStatus.REFUNDED;
            case REMOTE_REFUND_STATUS_REFUND_FAILED -> RemoteRefundStatus.REFUND_FAILED;
            default -> RemoteRefundStatus.PROCESSING;
        };
    }
}
