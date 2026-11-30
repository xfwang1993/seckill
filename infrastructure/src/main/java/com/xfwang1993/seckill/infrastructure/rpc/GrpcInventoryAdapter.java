package com.xfwang1993.seckill.infrastructure.rpc;

import com.xfwang1993.seckill.application.port.InventorySystemPort;
import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.BatchGetSkuInfoRequest;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.BatchGetSkuInfoResponse;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.ChannelDeductionLedgerItem;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.DeductChannelInventoryRequest;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.DeductChannelInventoryResponse;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.InventoryServiceGrpc;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.QueryChannelDeductionLedgerRequest;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.QueryChannelDeductionLedgerResponse;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.SkuInfo;
import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadConfig;
import io.github.resilience4j.bulkhead.BulkheadFullException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * gRPC adapter for {@code InventoryService} with separate circuit breakers & bulkheads for online catalog/deduct
 * vs offline reconciliation ledger scans (T015, T116).
 */
public final class GrpcInventoryAdapter implements InventorySystemPort {

    private static final int MAX_RECONCILE_PAGES = 500;

    private final List<InventoryServiceGrpc.InventoryServiceBlockingStub> stubs;
    private final AtomicInteger roundRobin = new AtomicInteger(0);
    private final long skuQueryDeadlineMs;
    private final long deductDeadlineMs;
    private final long ledgerDeadlineMs;
    private final CircuitBreaker skuQueryCircuitBreaker;
    private final CircuitBreaker deductCircuitBreaker;
    private final CircuitBreaker reconcileCircuitBreaker;
    private final Bulkhead bulkhead;
    private final Bulkhead reconcileBulkhead;
    private final PurchaseMetricsPort metricsPort;

    public GrpcInventoryAdapter(
            List<ManagedChannel> channels,
            long skuQueryDeadlineMs,
            long deductDeadlineMs,
            long ledgerDeadlineMs,
            CircuitBreaker skuQueryCircuitBreaker,
            CircuitBreaker deductCircuitBreaker,
            Bulkhead bulkhead,
            PurchaseMetricsPort metricsPort) {
        this(channels, skuQueryDeadlineMs, deductDeadlineMs, ledgerDeadlineMs,
                skuQueryCircuitBreaker, deductCircuitBreaker,
                CircuitBreaker.of("inventoryReconcile", CircuitBreakerConfig.custom()
                        .failureRateThreshold(50).slidingWindowSize(10).minimumNumberOfCalls(5)
                        .waitDurationInOpenState(Duration.ofSeconds(10)).permittedNumberOfCallsInHalfOpenState(3).build()),
                bulkhead,
                Bulkhead.of("inventoryReconcileBulkhead", BulkheadConfig.custom()
                        .maxWaitDuration(Duration.ZERO).maxConcurrentCalls(4).build()),
                metricsPort);
    }

    public GrpcInventoryAdapter(
            List<ManagedChannel> channels,
            long skuQueryDeadlineMs,
            long deductDeadlineMs,
            long ledgerDeadlineMs,
            CircuitBreaker skuQueryCircuitBreaker,
            CircuitBreaker deductCircuitBreaker,
            CircuitBreaker reconcileCircuitBreaker,
            Bulkhead bulkhead,
            Bulkhead reconcileBulkhead,
            PurchaseMetricsPort metricsPort) {
        if (channels == null || channels.isEmpty()) {
            throw new IllegalArgumentException("channels must not be empty");
        }
        this.stubs = channels.stream().map(InventoryServiceGrpc::newBlockingStub).toList();
        this.skuQueryDeadlineMs = skuQueryDeadlineMs;
        this.deductDeadlineMs = deductDeadlineMs;
        this.ledgerDeadlineMs = ledgerDeadlineMs;
        this.skuQueryCircuitBreaker = Objects.requireNonNull(skuQueryCircuitBreaker);
        this.deductCircuitBreaker = Objects.requireNonNull(deductCircuitBreaker);
        this.reconcileCircuitBreaker = Objects.requireNonNull(reconcileCircuitBreaker);
        this.bulkhead = Objects.requireNonNull(bulkhead);
        this.reconcileBulkhead = Objects.requireNonNull(reconcileBulkhead);
        this.metricsPort = Objects.requireNonNull(metricsPort);
    }

    public Bulkhead bulkhead() {
        return bulkhead;
    }

    public Bulkhead reconcileBulkhead() {
        return reconcileBulkhead;
    }

    @Override
    public Map<String, SkuDisplayInfo> batchGetSkuInfo(Collection<String> skuIds) {
        long startNanos = System.nanoTime();
        String statusTag = "unavailable";
        try {
            BatchGetSkuInfoRequest req = BatchGetSkuInfoRequest.newBuilder().addAllSkuIds(skuIds).build();
            BatchGetSkuInfoResponse resp = Bulkhead.decorateSupplier(
                    bulkhead,
                    CircuitBreaker.decorateSupplier(skuQueryCircuitBreaker, () ->
                            nextStub().withDeadlineAfter(skuQueryDeadlineMs, TimeUnit.MILLISECONDS).batchGetSkuInfo(req))
            ).get();
            statusTag = "ok";
            Map<String, SkuDisplayInfo> result = new LinkedHashMap<>();
            for (SkuInfo info : resp.getItemsList()) {
                result.put(info.getSkuId(), new SkuDisplayInfo(
                        info.getSkuId(), info.getSkuName(), info.getImageUrl(), info.getExists()));
            }
            return result;
        } catch (CallNotPermittedException | BulkheadFullException ex) {
            statusTag = "circuit_open";
            throw new DomainException(BusinessErrorCode.DEPENDENCY_UNAVAILABLE, "外部商品系统熔断", ex);
        } catch (StatusRuntimeException ex) {
            statusTag = ex.getStatus().getCode() == Status.Code.DEADLINE_EXCEEDED ? "timeout" : "unavailable";
            throw new DomainException(BusinessErrorCode.DEPENDENCY_UNAVAILABLE, "外部商品系统不可用", ex);
        } finally {
            metricsPort.recordRpcDuration("inventory", "BatchGetSkuInfo", statusTag, Duration.ofNanos(System.nanoTime() - startNanos));
        }
    }

    @Override
    public DeductChannelResult deductChannelInventory(long orderId, long campaignId, String skuId, int quantity, Instant paidAt) {
        long startNanos = System.nanoTime();
        String statusTag = "unavailable";
        try {
            DeductChannelInventoryRequest req = DeductChannelInventoryRequest.newBuilder()
                    .setIdempotencyKey(Long.toString(orderId))
                    .setCampaignId(Long.toString(campaignId))
                    .setSkuId(skuId)
                    .setQuantity(quantity)
                    .setPaidAtEpochMs(paidAt.toEpochMilli())
                    .build();
            DeductChannelInventoryResponse resp = Bulkhead.decorateSupplier(
                    bulkhead,
                    CircuitBreaker.decorateSupplier(deductCircuitBreaker, () ->
                            nextStub().withDeadlineAfter(deductDeadlineMs, TimeUnit.MILLISECONDS).deductChannelInventory(req))
            ).get();
            DeductStatus mapped = switch (resp.getStatus()) {
                case DEDUCT_CHANNEL_STATUS_DEDUCTED -> DeductStatus.DEDUCTED;
                case DEDUCT_CHANNEL_STATUS_ALREADY_DEDUCTED -> DeductStatus.ALREADY_DEDUCTED;
                case DEDUCT_CHANNEL_STATUS_INSUFFICIENT -> DeductStatus.INSUFFICIENT;
                default -> DeductStatus.RETRYABLE_ERROR;
            };
            statusTag = mapped == DeductStatus.DEDUCTED || mapped == DeductStatus.ALREADY_DEDUCTED ? "ok" : "business_error";
            return new DeductChannelResult(mapped, resp.getExternalDeductId(), resp.getErrorMessage());
        } catch (CallNotPermittedException | BulkheadFullException ex) {
            statusTag = "circuit_open";
            throw new DomainException(BusinessErrorCode.DEPENDENCY_UNAVAILABLE, "外部库存扣减熔断", ex);
        } catch (StatusRuntimeException ex) {
            statusTag = ex.getStatus().getCode() == Status.Code.DEADLINE_EXCEEDED ? "timeout" : "unavailable";
            throw new DomainException(BusinessErrorCode.DEPENDENCY_UNAVAILABLE, "外部库存扣减失败", ex);
        } finally {
            metricsPort.recordRpcDuration("inventory", "DeductChannelInventory", statusTag, Duration.ofNanos(System.nanoTime() - startNanos));
        }
    }

    @Override
    public List<ExternalDeductionLedgerItem> queryChannelDeductionLedger(long campaignId, String skuId, Instant start, Instant end) {
        long startNanos = System.nanoTime();
        String statusTag = "unavailable";
        try {
            List<ExternalDeductionLedgerItem> all = new ArrayList<>();
            Set<String> seenTokens = new HashSet<>();
            String pageToken = "";
            for (int page = 0; page < MAX_RECONCILE_PAGES; page++) {
                final String token = pageToken;
                QueryChannelDeductionLedgerRequest req = QueryChannelDeductionLedgerRequest.newBuilder()
                        .setCampaignId(Long.toString(campaignId))
                        .setSkuId(skuId == null ? "" : skuId)
                        .setStartEpochMs(start == null ? 0L : start.toEpochMilli())
                        .setEndEpochMs(end == null ? Long.MAX_VALUE : end.toEpochMilli())
                        .setPageToken(token)
                        .setPageSize(500)
                        .build();
                QueryChannelDeductionLedgerResponse resp = Bulkhead.decorateSupplier(
                        reconcileBulkhead,
                        CircuitBreaker.decorateSupplier(reconcileCircuitBreaker, () ->
                                nextStub().withDeadlineAfter(ledgerDeadlineMs, TimeUnit.MILLISECONDS)
                                        .queryChannelDeductionLedger(req))
                ).get();
                for (ChannelDeductionLedgerItem item : resp.getItemsList()) {
                    all.add(new ExternalDeductionLedgerItem(
                            Long.parseLong(item.getIdempotencyKey()),
                            Long.parseLong(item.getCampaignId()),
                            item.getSkuId(),
                            item.getQuantity(),
                            item.getExternalDeductId(),
                            Instant.ofEpochMilli(item.getDeductedAtEpochMs())
                    ));
                }
                pageToken = resp.getNextPageToken();
                if (pageToken == null || pageToken.isBlank() || !seenTokens.add(pageToken)) {
                    break;
                }
            }
            statusTag = "ok";
            return all;
        } catch (CallNotPermittedException | BulkheadFullException ex) {
            statusTag = "circuit_open";
            throw new DomainException(BusinessErrorCode.DEPENDENCY_UNAVAILABLE, "外部库存对账查询熔断", ex);
        } catch (StatusRuntimeException ex) {
            statusTag = ex.getStatus().getCode() == Status.Code.DEADLINE_EXCEEDED ? "timeout" : "unavailable";
            throw new DomainException(BusinessErrorCode.DEPENDENCY_UNAVAILABLE, "外部库存流水查询失败", ex);
        } finally {
            metricsPort.recordRpcDuration("inventory", "QueryChannelDeductionLedger", statusTag, Duration.ofNanos(System.nanoTime() - startNanos));
        }
    }

    private InventoryServiceGrpc.InventoryServiceBlockingStub nextStub() {
        return stubs.get(Math.floorMod(roundRobin.getAndIncrement(), stubs.size()));
    }
}
