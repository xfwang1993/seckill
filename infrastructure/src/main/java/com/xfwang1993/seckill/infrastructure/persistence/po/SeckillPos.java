package com.xfwang1993.seckill.infrastructure.persistence.po;

import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * MyBatis-Plus persistent objects for the 6 authoritative MySQL tables (data-model.md §3).
 */
public final class SeckillPos {

    private SeckillPos() {
    }

    @TableName("seckill_campaign")
    public static class CampaignPo {
        @TableId
        public Long campaignId;
        public String name;
        public String idempotencyKey;
        public String idempotencyHash;
        public Instant startTime;
        public Instant endTime;
        public Boolean canceled;
        public Instant canceledAt;
        public Long version;
        public Instant createdAt;
        public Instant updatedAt;
    }

    @TableName("seckill_campaign_sku")
    public static class CampaignSkuPo {
        public Long campaignId;
        public String skuId;
        public BigDecimal activityPrice;
        public Integer perUserLimit;
        public Integer totalStock;
        public Integer remainingStock;
        public Integer pendingStock;
        public Integer soldStock;
        public Integer externalDeductedStock;
        public Long version;
    }

    @TableName("seckill_order")
    public static class SeckillOrderPo {
        @TableId
        public Long orderId;
        public Long ticketId;
        public String userId;
        public Long campaignId;
        public String skuId;
        public Integer quantity;
        public BigDecimal activityPrice;
        public String status;
        public Long activeKey;
        public String paymentId;
        public Instant paymentCreatedAt;
        public Instant payExpireTime;
        public Instant paidAt;
        public Instant paidEventTime;
        public BigDecimal paidAmount;
        public String cancelReason;
        public Instant canceledAt;
        public String refundStatus;
        public String paymentSyncState;
        public Boolean paymentRpcAmbiguous;
        public String channelDeductStatus;
        public Boolean redisSynced;
        public Long version;
        public Instant createdAt;
        public Instant updatedAt;
    }

    @TableName("seckill_refund_record")
    public static class RefundRecordPo {
        @TableId
        public Long refundId;
        public Long orderId;
        public String paymentId;
        public String reason;
        public BigDecimal paidAmount;
        public Instant paidEventTime;
        public String status;
        public String externalRefundId;
        public String failReason;
        public Integer retryCount;
        public Long leaseVersion;
        public Instant nextRetryAt;
        public Instant createdAt;
        public Instant updatedAt;
    }

    @TableName("seckill_audit_event")
    public static class AuditEventPo {
        @TableId
        public Long eventId;
        public Long campaignId;
        public String skuId;
        public Long orderId;
        public String userId;
        public String eventType;
        public Integer stockDelta;
        public String bizRefId;
        public String detail;
        public String source;
        public Instant occurredAt;
    }

    @TableName("seckill_reconciliation_diff")
    public static class ReconciliationDiffPo {
        @TableId
        public Long diffId;
        public String batchKey;
        public String domain;
        public String diffType;
        public String severity;
        public Long campaignId;
        public String skuId;
        public Long orderId;
        public String paymentId;
        public String expectedDetail;
        public String actualDetail;
        public String resolutionStatus;
        public Instant resolvedAt;
        public Instant createdAt;
        public Instant updatedAt;
    }
}
