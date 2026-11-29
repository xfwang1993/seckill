package com.xfwang1993.seckill.infrastructure.standalone;

import com.xfwang1993.seckill.application.port.InventorySystemPort;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;

import java.time.Instant;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Default standalone {@link InventorySystemPort} adapter with configurable SKU catalog,
 * idempotent {@code orderId} deduction ledger, and fault-injection hooks for tests.
 */
public final class StandaloneInventoryAdapter implements InventorySystemPort {

    private final Map<String, SkuDisplayInfo> knownSkus = new ConcurrentHashMap<>();
    private final Set<String> missingSkus = ConcurrentHashMap.newKeySet();
    private final Map<Long, ExternalDeductionLedgerItem> deductionLedger = new ConcurrentHashMap<>();
    private final AtomicBoolean catalogUnavailable = new AtomicBoolean(false);
    private final AtomicBoolean deductUnavailable = new AtomicBoolean(false);
    private final AtomicLong deductCallCount = new AtomicLong(0);
    private final AtomicLong deductSeq = new AtomicLong(1);

    public void registerSku(String skuId, String skuName, String imageUrl) {
        missingSkus.remove(skuId);
        knownSkus.put(skuId, new SkuDisplayInfo(skuId, skuName, imageUrl, true));
    }

    public void markSkuMissing(String skuId) {
        knownSkus.remove(skuId);
        missingSkus.add(skuId);
    }

    public void setCatalogUnavailable(boolean unavailable) {
        this.catalogUnavailable.set(unavailable);
    }

    public void setDeductUnavailable(boolean unavailable) {
        this.deductUnavailable.set(unavailable);
    }

    public long getDeductCallCount() {
        return deductCallCount.get();
    }

    public Map<Long, ExternalDeductionLedgerItem> ledgerSnapshot() {
        return Map.copyOf(deductionLedger);
    }

    @Override
    public Map<String, SkuDisplayInfo> batchGetSkuInfo(Collection<String> skuIds) {
        if (catalogUnavailable.get()) {
            throw new DomainException(BusinessErrorCode.DEPENDENCY_UNAVAILABLE, "外部商品系统不可用");
        }
        Map<String, SkuDisplayInfo> result = new LinkedHashMap<>();
        for (String skuId : skuIds) {
            if (missingSkus.contains(skuId) || skuId.startsWith("MISSING-") || skuId.startsWith("INVALID-")) {
                result.put(skuId, new SkuDisplayInfo(skuId, null, null, false));
            } else {
                SkuDisplayInfo info = knownSkus.computeIfAbsent(
                        skuId, id -> new SkuDisplayInfo(id, "秒杀商品-" + id, "https://cdn.example.com/" + id + ".png", true));
                result.put(skuId, info);
            }
        }
        return result;
    }

    @Override
    public DeductChannelResult deductChannelInventory(long orderId, long campaignId, String skuId, int quantity, Instant paidAt) {
        deductCallCount.incrementAndGet();
        if (deductUnavailable.get()) {
            throw new DomainException(BusinessErrorCode.DEPENDENCY_UNAVAILABLE, "外部库存扣减服务不可用");
        }
        ExternalDeductionLedgerItem existing = deductionLedger.get(orderId);
        if (existing != null) {
            return new DeductChannelResult(DeductStatus.ALREADY_DEDUCTED, existing.externalDeductId(), null);
        }
        String extId = "EXT-DEDUCT-" + deductSeq.getAndIncrement();
        ExternalDeductionLedgerItem item = new ExternalDeductionLedgerItem(orderId, campaignId, skuId, quantity, extId, paidAt);
        ExternalDeductionLedgerItem race = deductionLedger.putIfAbsent(orderId, item);
        if (race != null) {
            return new DeductChannelResult(DeductStatus.ALREADY_DEDUCTED, race.externalDeductId(), null);
        }
        return new DeductChannelResult(DeductStatus.DEDUCTED, extId, null);
    }

    @Override
    public List<ExternalDeductionLedgerItem> queryChannelDeductionLedger(long campaignId, String skuId, Instant start, Instant end) {
        return deductionLedger.values().stream()
                .filter(i -> i.campaignId() == campaignId)
                .filter(i -> skuId == null || skuId.isBlank() || skuId.equals(i.skuId()))
                .filter(i -> (start == null || !i.deductedAt().isBefore(start)) && (end == null || !i.deductedAt().isAfter(end)))
                .toList();
    }
}
