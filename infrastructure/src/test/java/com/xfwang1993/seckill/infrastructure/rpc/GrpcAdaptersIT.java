package com.xfwang1993.seckill.infrastructure.rpc;

import com.xfwang1993.seckill.application.port.InventorySystemPort;
import com.xfwang1993.seckill.application.port.PaymentGatewayPort;
import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.*;
import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.grpc.CallOptions;
import io.grpc.ClientCall;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/**
 * Comprehensive unit & contract test suite for {@link GrpcAuthAdapter}, {@link GrpcInventoryAdapter},
 * and {@link GrpcPaymentAdapter} (T132, T097, T116).
 */
class GrpcAdaptersIT {

    @Test
    void grpcAuthAdapterCoversValidRejectedEmptyTimeoutCircuitOpenAndRetry() {
        PurchaseMetricsPort metrics = mock(PurchaseMetricsPort.class);
        AtomicInteger calls = new AtomicInteger();
        ManagedChannel channel = stubChannel(req -> {
            VerifyCookieRequest r = (VerifyCookieRequest) req;
            int n = calls.incrementAndGet();
            return switch (r.getCookieHeader()) {
                case "ok" -> VerifyCookieResponse.newBuilder().setValid(true).setUserId("u-42").build();
                case "invalid" -> VerifyCookieResponse.newBuilder().setValid(false).setRejectReason("EXPIRED").build();
                case "timeout" -> throw Status.DEADLINE_EXCEEDED.asRuntimeException();
                case "flaky" -> {
                    if (n == 1) throw Status.UNAVAILABLE.asRuntimeException();
                    yield VerifyCookieResponse.newBuilder().setValid(true).setUserId("u-retry").build();
                }
                default -> throw Status.UNAVAILABLE.asRuntimeException();
            };
        });

        CircuitBreaker cb = CircuitBreaker.ofDefaults("auth-test");
        GrpcAuthAdapter adapter = new GrpcAuthAdapter(List.of(channel), 500, cb, Bulkhead.ofDefaults("auth-bh"), metrics);

        assertThat(adapter.verifyCookie("  ").valid()).isFalse();
        assertThat(adapter.verifyCookie("ok").userId()).isEqualTo("u-42");
        assertThat(adapter.verifyCookie("invalid").rejectReason()).isEqualTo("EXPIRED");

        calls.set(0);
        assertThat(adapter.verifyCookie("flaky").userId()).isEqualTo("u-retry");
        assertThat(calls.get()).isEqualTo(2);

        DomainException timeoutEx = assertThrows(DomainException.class, () -> adapter.verifyCookie("timeout"));
        assertThat(timeoutEx.errorCode()).isEqualTo(BusinessErrorCode.SYSTEM_BUSY);
        verify(metrics).recordRpcDuration(eq("auth"), eq("VerifyCookie"), eq("timeout"), any(Duration.class));

        cb.transitionToForcedOpenState();
        DomainException openEx = assertThrows(DomainException.class, () -> adapter.verifyCookie("ok"));
        assertThat(openEx.errorCode()).isEqualTo(BusinessErrorCode.SYSTEM_BUSY);
        verify(metrics).recordRpcDuration(eq("auth"), eq("VerifyCookie"), eq("circuit_open"), any(Duration.class));
    }

    @Test
    void grpcInventoryAdapterCoversCatalogAllDeductStatusesAndPaginatedLedger() {
        PurchaseMetricsPort metrics = mock(PurchaseMetricsPort.class);
        ManagedChannel channel = stubChannel(req -> {
            if (req instanceof BatchGetSkuInfoRequest r) {
                assertThat(r.getSkuIdsList()).containsExactly("sku-1", "sku-miss");
                return BatchGetSkuInfoResponse.newBuilder()
                        .addItems(SkuInfo.newBuilder().setSkuId("sku-1").setSkuName("Phone").setImageUrl("https://img/1").setExists(true))
                        .addItems(SkuInfo.newBuilder().setSkuId("sku-miss").setExists(false))
                        .build();
            }
            if (req instanceof DeductChannelInventoryRequest r) {
                assertThat(r.getQuantity()).isEqualTo(1);
                DeductChannelStatus status = switch (r.getSkuId()) {
                    case "s-ok" -> DeductChannelStatus.DEDUCT_CHANNEL_STATUS_DEDUCTED;
                    case "s-dup" -> DeductChannelStatus.DEDUCT_CHANNEL_STATUS_ALREADY_DEDUCTED;
                    case "s-insuff" -> DeductChannelStatus.DEDUCT_CHANNEL_STATUS_INSUFFICIENT;
                    default -> DeductChannelStatus.DEDUCT_CHANNEL_STATUS_RETRYABLE_ERROR;
                };
                return DeductChannelInventoryResponse.newBuilder()
                        .setStatus(status).setExternalDeductId("EXT-" + r.getIdempotencyKey()).build();
            }
            if (req instanceof QueryChannelDeductionLedgerRequest r) {
                if (r.getPageToken().isEmpty()) {
                    return QueryChannelDeductionLedgerResponse.newBuilder()
                            .addItems(ChannelDeductionLedgerItem.newBuilder()
                                    .setIdempotencyKey("101").setCampaignId("7").setSkuId("s-ok")
                                    .setQuantity(1).setExternalDeductId("EXT-101").setDeductedAtEpochMs(1_000L))
                            .setNextPageToken("p2").build();
                }
                return QueryChannelDeductionLedgerResponse.newBuilder()
                        .addItems(ChannelDeductionLedgerItem.newBuilder()
                                .setIdempotencyKey("102").setCampaignId("7").setSkuId("s-ok")
                                .setQuantity(1).setExternalDeductId("EXT-102").setDeductedAtEpochMs(2_000L))
                        .build();
            }
            throw new IllegalArgumentException("Unexpected request: " + req);
        });

        GrpcInventoryAdapter adapter = new GrpcInventoryAdapter(
                List.of(channel), 150, 1000, 2000,
                CircuitBreaker.ofDefaults("sku"), CircuitBreaker.ofDefaults("deduct"),
                Bulkhead.ofDefaults("inv"), metrics);

        var info = adapter.batchGetSkuInfo(List.of("sku-1", "sku-miss"));
        assertThat(info.get("sku-1").exists()).isTrue();
        assertThat(info.get("sku-1").skuName()).isEqualTo("Phone");
        assertThat(info.get("sku-miss").exists()).isFalse();

        assertThat(adapter.deductChannelInventory(1L, 7L, "s-ok", 1, Instant.EPOCH).status())
                .isEqualTo(InventorySystemPort.DeductStatus.DEDUCTED);
        assertThat(adapter.deductChannelInventory(2L, 7L, "s-dup", 1, Instant.EPOCH).status())
                .isEqualTo(InventorySystemPort.DeductStatus.ALREADY_DEDUCTED);
        assertThat(adapter.deductChannelInventory(3L, 7L, "s-insuff", 1, Instant.EPOCH).status())
                .isEqualTo(InventorySystemPort.DeductStatus.INSUFFICIENT);
        assertThat(adapter.deductChannelInventory(4L, 7L, "s-retry", 1, Instant.EPOCH).status())
                .isEqualTo(InventorySystemPort.DeductStatus.RETRYABLE_ERROR);

        var ledger = adapter.queryChannelDeductionLedger(7L, "s-ok", Instant.EPOCH, Instant.ofEpochMilli(5_000L));
        assertThat(ledger).hasSize(2);
        assertThat(ledger.get(0).orderId()).isEqualTo(101L);
        assertThat(ledger.get(1).orderId()).isEqualTo(102L);
    }

    @Test
    void grpcPaymentAdapterCoversCreateQueryUnknownMappingRefundAndReconciliationLedger() {
        PurchaseMetricsPort metrics = mock(PurchaseMetricsPort.class);
        ManagedChannel channel = stubChannel(req -> {
            if (req instanceof CreatePaymentRequest r) {
                assertThat(r.getQuantity()).isEqualTo(1);
                return CreatePaymentResponse.newBuilder()
                        .setPaymentId("PAY-" + r.getIdempotencyKey())
                        .setCreatedAtEpochMs(5_000L)
                        .setAlreadyExisted(true)
                        .build();
            }
            if (req instanceof QueryPaymentStatusRequest r) {
                RemotePaymentStatus protoStatus = switch (r.getPaymentId()) {
                    case "p-paid" -> RemotePaymentStatus.REMOTE_PAYMENT_STATUS_PAID;
                    case "p-unpaid" -> RemotePaymentStatus.REMOTE_PAYMENT_STATUS_UNPAID;
                    case "p-closed" -> RemotePaymentStatus.REMOTE_PAYMENT_STATUS_CLOSED;
                    case "p-failed" -> RemotePaymentStatus.REMOTE_PAYMENT_STATUS_FAILED;
                    case "p-notfound" -> RemotePaymentStatus.REMOTE_PAYMENT_STATUS_NOT_FOUND;
                    default -> RemotePaymentStatus.REMOTE_PAYMENT_STATUS_UNSPECIFIED;
                };
                return QueryPaymentStatusResponse.newBuilder()
                        .setPaymentId(r.getPaymentId())
                        .setOrderId("88")
                        .setStatus(protoStatus)
                        .setPaidAtEpochMs(9_000L)
                        .setPaidAmount("19.99")
                        .build();
            }
            if (req instanceof RefundRequest r) {
                RemoteRefundStatus rs = switch (r.getPaymentId()) {
                    case "rf-ok" -> RemoteRefundStatus.REMOTE_REFUND_STATUS_REFUNDED;
                    case "rf-fail" -> RemoteRefundStatus.REMOTE_REFUND_STATUS_REFUND_FAILED;
                    default -> RemoteRefundStatus.REMOTE_REFUND_STATUS_PROCESSING;
                };
                return RefundResponse.newBuilder()
                        .setPaymentId(r.getPaymentId()).setExternalRefundId("ERF-1").setStatus(rs).setFailReason("ERR").build();
            }
            if (req instanceof QueryPaymentReconciliationRequest r) {
                return QueryPaymentReconciliationResponse.newBuilder()
                        .addItems(PaymentReconciliationItem.newBuilder()
                                .setPaymentId("p-paid").setOrderId("88")
                                .setPaymentStatus(RemotePaymentStatus.REMOTE_PAYMENT_STATUS_PAID)
                                .setRefundStatus(RemoteRefundStatus.REMOTE_REFUND_STATUS_REFUNDED)
                                .setPaidAtEpochMs(9_000L).setPaidAmount("19.99"))
                        .build();
            }
            throw new IllegalArgumentException("Unexpected request: " + req);
        });

        CircuitBreaker reconcileCb = CircuitBreaker.ofDefaults("pay-rec-cb");
        Bulkhead reconcileBh = Bulkhead.of("pay-rec-bh", BulkheadConfig.custom()
                .maxWaitDuration(Duration.ZERO).maxConcurrentCalls(2).build());
        GrpcPaymentAdapter adapter = new GrpcPaymentAdapter(
                List.of(channel), 800, 1000, 1500, 3000,
                CircuitBreaker.ofDefaults("create"), CircuitBreaker.ofDefaults("query"),
                CircuitBreaker.ofDefaults("refund"), reconcileCb,
                Bulkhead.ofDefaults("pay-bh"), reconcileBh, metrics);

        var created = adapter.createPayment(88L, "u1", "sku-1", 1);
        assertThat(created.paymentId()).isEqualTo("PAY-88");
        assertThat(created.alreadyExisted()).isTrue();

        assertThat(adapter.queryPaymentStatus("p-paid").status()).isEqualTo(PaymentGatewayPort.RemotePaymentStatus.PAID);
        assertThat(adapter.queryPaymentStatus("p-paid").paidAmount()).isEqualByComparingTo(new BigDecimal("19.99"));
        assertThat(adapter.queryPaymentStatus("p-unpaid").status()).isEqualTo(PaymentGatewayPort.RemotePaymentStatus.UNPAID);
        assertThat(adapter.queryPaymentStatus("p-closed").status()).isEqualTo(PaymentGatewayPort.RemotePaymentStatus.CLOSED);
        assertThat(adapter.queryPaymentStatus("p-failed").status()).isEqualTo(PaymentGatewayPort.RemotePaymentStatus.FAILED);
        assertThat(adapter.queryPaymentStatus("p-notfound").status()).isEqualTo(PaymentGatewayPort.RemotePaymentStatus.NOT_FOUND);
        // T097: UNSPECIFIED MUST map to UNKNOWN, never UNPAID.
        assertThat(adapter.queryPaymentStatus("p-unknown").status()).isEqualTo(PaymentGatewayPort.RemotePaymentStatus.UNKNOWN);

        assertThat(adapter.refund("rf-ok", 88L, "DUP").status()).isEqualTo(PaymentGatewayPort.RemoteRefundStatus.REFUNDED);
        assertThat(adapter.refund("rf-fail", 88L, "DUP").status()).isEqualTo(PaymentGatewayPort.RemoteRefundStatus.REFUND_FAILED);
        assertThat(adapter.refund("rf-proc", 88L, "DUP").status()).isEqualTo(PaymentGatewayPort.RemoteRefundStatus.PROCESSING);

        var rec = adapter.queryPaymentReconciliationRecords(Instant.EPOCH, Instant.ofEpochMilli(20_000L));
        assertThat(rec).hasSize(1);
        assertThat(rec.getFirst().refundStatus()).isEqualTo(PaymentGatewayPort.RemoteRefundStatus.REFUNDED);

        reconcileCb.transitionToForcedOpenState();
        DomainException cbEx = assertThrows(DomainException.class,
                () -> adapter.queryPaymentReconciliationRecords(Instant.EPOCH, Instant.now()));
        assertThat(cbEx.errorCode()).isEqualTo(BusinessErrorCode.PAYMENT_UNAVAILABLE);
    }

    private static ManagedChannel stubChannel(Function<Object, Object> handler) {
        return new ManagedChannel() {
            @Override public ManagedChannel shutdown() { return this; }
            @Override public boolean isShutdown() { return false; }
            @Override public boolean isTerminated() { return false; }
            @Override public ManagedChannel shutdownNow() { return this; }
            @Override public boolean awaitTermination(long timeout, TimeUnit unit) { return true; }
            @Override public String authority() { return "stub"; }

            @Override
            @SuppressWarnings("unchecked")
            public <ReqT, RespT> ClientCall<ReqT, RespT> newCall(
                    MethodDescriptor<ReqT, RespT> methodDescriptor, CallOptions callOptions) {
                return new ClientCall<>() {
                    private Listener<RespT> listener;
                    @Override public void start(Listener<RespT> responseListener, Metadata headers) { this.listener = responseListener; }
                    @Override public void request(int numMessages) {}
                    @Override public void cancel(String message, Throwable cause) {}
                    @Override public void halfClose() {}
                    @Override public void sendMessage(ReqT message) {
                        try {
                            RespT resp = (RespT) handler.apply(message);
                            listener.onHeaders(new Metadata());
                            listener.onMessage(resp);
                            listener.onClose(Status.OK, new Metadata());
                        } catch (StatusRuntimeException sre) {
                            listener.onClose(sre.getStatus(), new Metadata());
                        }
                    }
                };
            }
        };
    }
}
