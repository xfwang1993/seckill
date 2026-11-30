package com.xfwang1993.seckill.infrastructure.persistence.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.xfwang1993.seckill.infrastructure.persistence.po.SeckillPos;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.Instant;
import java.util.List;

/**
 * MyBatis-Plus mapper for {@code seckill_refund_record}, {@code seckill_audit_event}, and {@code seckill_reconciliation_diff}.
 */
@Mapper
public interface AuxiliaryTableMapper extends BaseMapper<SeckillPos.RefundRecordPo> {

    @Insert("""
            INSERT IGNORE INTO seckill_refund_record
                (refund_id, order_id, payment_id, reason, paid_amount, paid_event_time, status,
                 external_refund_id, fail_reason, retry_count, lease_version, next_retry_at, created_at, updated_at)
            VALUES
                (#{refundId}, #{orderId}, #{paymentId}, #{reason}, #{paidAmount}, #{paidEventTime}, #{status},
                 #{externalRefundId}, #{failReason}, #{retryCount}, #{leaseVersion}, #{nextRetryAt}, #{createdAt}, #{updatedAt})
            """)
    int insertRefundIgnore(SeckillPos.RefundRecordPo po);

    @Update("""
            UPDATE seckill_refund_record
               SET next_retry_at = #{leaseUntil},
                   lease_version = lease_version + 1
             WHERE payment_id = #{paymentId}
               AND status = 'REFUNDING'
               AND next_retry_at <= #{now}
            """)
    int claimRefund(@Param("paymentId") String paymentId, @Param("now") Instant now, @Param("leaseUntil") Instant leaseUntil);

    @Update("""
            UPDATE seckill_refund_record
               SET status = #{r.status},
                   external_refund_id = #{r.externalRefundId},
                   fail_reason = #{r.failReason},
                   retry_count = #{r.retryCount},
                   next_retry_at = #{r.nextRetryAt},
                   lease_version = lease_version + 1,
                   updated_at = #{r.updatedAt}
             WHERE refund_id = #{r.refundId}
               AND status = 'REFUNDING'
               AND lease_version = #{expectedLeaseVersion}
            """)
    int casUpdateClaimedRefund(
            @Param("r") SeckillPos.RefundRecordPo po,
            @Param("expectedLeaseVersion") long expectedLeaseVersion);

    @Update("""
            UPDATE seckill_refund_record
               SET status = #{status},
                   external_refund_id = #{externalRefundId},
                   fail_reason = #{failReason},
                   retry_count = #{retryCount},
                   next_retry_at = #{nextRetryAt},
                   updated_at = #{updatedAt}
             WHERE refund_id = #{refundId}
            """)
    int updateRefundExplicit(SeckillPos.RefundRecordPo po);

    @Select("SELECT * FROM seckill_refund_record WHERE payment_id = #{paymentId}")
    SeckillPos.RefundRecordPo selectRefundByPaymentId(@Param("paymentId") String paymentId);

    @Select("SELECT * FROM seckill_refund_record WHERE order_id = #{orderId}")
    List<SeckillPos.RefundRecordPo> selectRefundsByOrderId(@Param("orderId") long orderId);

    @Select("SELECT * FROM seckill_refund_record WHERE status = 'REFUNDING' AND next_retry_at <= #{now} ORDER BY next_retry_at ASC, refund_id ASC LIMIT #{limit}")
    List<SeckillPos.RefundRecordPo> selectRefundingDue(@Param("now") Instant now, @Param("limit") int limit);

    @Select("""
            <script>
            SELECT * FROM seckill_refund_record WHERE status = 'REFUNDING' AND next_retry_at &lt;= #{now}
            <if test="afterNextRetryAt != null">
              AND (next_retry_at > #{afterNextRetryAt} OR (next_retry_at = #{afterNextRetryAt} AND refund_id > #{afterRefundId}))
            </if>
            ORDER BY next_retry_at ASC, refund_id ASC LIMIT #{limit}
            </script>
            """)
    List<SeckillPos.RefundRecordPo> selectRefundingDuePaged(
            @Param("now") Instant now,
            @Param("afterNextRetryAt") Instant afterNextRetryAt,
            @Param("afterRefundId") long afterRefundId,
            @Param("limit") int limit);

    @Select("SELECT COUNT(1) FROM seckill_refund_record WHERE status = 'REFUNDING' AND next_retry_at <= #{now}")
    long countRefundingDue(@Param("now") Instant now);

    @Select("SELECT * FROM seckill_refund_record WHERE status = 'REFUNDING' AND created_at <= #{createdBefore} ORDER BY created_at ASC, refund_id ASC LIMIT #{limit}")
    List<SeckillPos.RefundRecordPo> selectRefundingOlderThan(@Param("createdBefore") Instant createdBefore, @Param("limit") int limit);

    @Select("""
            <script>
            SELECT * FROM seckill_refund_record WHERE status = 'REFUNDING' AND created_at &lt;= #{createdBefore}
            <if test="afterCreatedAt != null">
              AND (created_at > #{afterCreatedAt} OR (created_at = #{afterCreatedAt} AND refund_id > #{afterRefundId}))
            </if>
            ORDER BY created_at ASC, refund_id ASC LIMIT #{limit}
            </script>
            """)
    List<SeckillPos.RefundRecordPo> selectRefundingOlderThanPaged(
            @Param("createdBefore") Instant createdBefore,
            @Param("afterCreatedAt") Instant afterCreatedAt,
            @Param("afterRefundId") long afterRefundId,
            @Param("limit") int limit);

    @Select("SELECT * FROM seckill_refund_record WHERE status = 'REFUND_FAILED' AND refund_id > #{afterRefundId} ORDER BY refund_id ASC LIMIT #{limit}")
    List<SeckillPos.RefundRecordPo> selectFailedRefundsPaged(
            @Param("afterRefundId") long afterRefundId,
            @Param("limit") int limit);

    @Insert("""
            INSERT IGNORE INTO seckill_audit_event
                (event_id, campaign_id, sku_id, order_id, user_id, event_type, stock_delta, biz_ref_id, detail, source, occurred_at)
            VALUES
                (#{eventId}, #{campaignId}, #{skuId}, #{orderId}, #{userId}, #{eventType}, #{stockDelta}, #{bizRefId}, #{detail}, #{source}, #{occurredAt})
            """)
    int insertAuditIgnore(SeckillPos.AuditEventPo po);

    @Insert("""
            <script>
            INSERT IGNORE INTO seckill_audit_event
                (event_id, campaign_id, sku_id, order_id, user_id, event_type, stock_delta, biz_ref_id, detail, source, occurred_at)
            VALUES
            <foreach collection="events" item="e" separator=",">
                (#{e.eventId}, #{e.campaignId}, #{e.skuId}, #{e.orderId}, #{e.userId}, #{e.eventType},
                 #{e.stockDelta}, #{e.bizRefId}, #{e.detail}, #{e.source}, #{e.occurredAt})
            </foreach>
            </script>
            """)
    int insertAuditBatchIgnore(@Param("events") List<SeckillPos.AuditEventPo> events);

    @Select("SELECT * FROM seckill_audit_event WHERE biz_ref_id = #{bizRefId} AND event_type = #{eventType} LIMIT 1")
    SeckillPos.AuditEventPo selectAuditByBizRefAndType(@Param("bizRefId") String bizRefId, @Param("eventType") String eventType);

    @Select("SELECT * FROM seckill_audit_event WHERE campaign_id = #{campaignId} AND sku_id = #{skuId}")
    List<SeckillPos.AuditEventPo> selectAuditsByCampaignAndSku(@Param("campaignId") long campaignId, @Param("skuId") String skuId);

    @Select("SELECT COUNT(1) FROM seckill_audit_event WHERE order_id = #{orderId} AND event_type = #{eventType}")
    long countAuditByOrderAndType(@Param("orderId") long orderId, @Param("eventType") String eventType);

    @Insert("""
            INSERT IGNORE INTO seckill_reconciliation_diff
                (diff_id, batch_key, domain, diff_type, severity, campaign_id, sku_id, order_id, payment_id,
                 expected_detail, actual_detail, resolution_status, resolved_at, created_at, updated_at)
            VALUES
                (#{diffId}, #{batchKey}, #{domain}, #{diffType}, #{severity}, #{campaignId}, #{skuId}, #{orderId}, #{paymentId},
                 #{expectedDetail}, #{actualDetail}, #{resolutionStatus}, #{resolvedAt}, #{createdAt}, #{updatedAt})
            """)
    int insertDiffIgnore(SeckillPos.ReconciliationDiffPo po);

    @Select("""
            SELECT * FROM seckill_reconciliation_diff
             WHERE domain = #{domain}
               AND diff_type = #{diffType}
               AND order_id = #{orderId}
               AND payment_id = #{paymentId}
               AND scope_campaign = #{scopeCampaign}
               AND scope_sku = #{scopeSku}
             LIMIT 1
            """)
    SeckillPos.ReconciliationDiffPo selectDiffByDedup(
            @Param("domain") String domain,
            @Param("diffType") String diffType,
            @Param("orderId") long orderId,
            @Param("paymentId") String paymentId,
            @Param("scopeCampaign") long scopeCampaign,
            @Param("scopeSku") String scopeSku);

    @Update("""
            UPDATE seckill_reconciliation_diff
               SET batch_key = #{batchKey},
                   severity = #{severity},
                   campaign_id = COALESCE(campaign_id, #{campaignId}),
                   sku_id = COALESCE(sku_id, #{skuId}),
                   actual_detail = #{actualDetail},
                   resolution_status = #{resolutionStatus},
                   resolved_at = #{resolvedAt},
                   updated_at = #{updatedAt}
             WHERE diff_id = #{diffId}
            """)
    int updateDiffLifecycle(SeckillPos.ReconciliationDiffPo po);

    @Update("""
            UPDATE seckill_reconciliation_diff
               SET resolution_status = 'AUTO_HEALED',
                   actual_detail = #{actualDetail},
                   resolved_at = #{resolvedAt},
                   updated_at = #{resolvedAt}
             WHERE domain = #{domain}
               AND diff_type = #{diffType}
               AND order_id = #{orderId}
               AND payment_id = #{paymentId}
               AND scope_campaign = #{scopeCampaign}
               AND scope_sku = #{scopeSku}
               AND resolution_status = 'OPEN'
            """)
    int markDiffResolved(
            @Param("domain") String domain,
            @Param("diffType") String diffType,
            @Param("orderId") long orderId,
            @Param("paymentId") String paymentId,
            @Param("scopeCampaign") long scopeCampaign,
            @Param("scopeSku") String scopeSku,
            @Param("actualDetail") String actualDetail,
            @Param("resolvedAt") Instant resolvedAt);

    @Select("SELECT * FROM seckill_reconciliation_diff WHERE domain = #{domain}")
    List<SeckillPos.ReconciliationDiffPo> selectDiffsByDomain(@Param("domain") String domain);

    @Select("SELECT * FROM seckill_reconciliation_diff WHERE resolution_status = 'OPEN'")
    List<SeckillPos.ReconciliationDiffPo> selectOpenDiffs();

    @Select("SELECT * FROM seckill_reconciliation_diff")
    List<SeckillPos.ReconciliationDiffPo> selectAllDiffs();
}
