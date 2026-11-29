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
                (refund_id, order_id, payment_id, reason, status, external_refund_id, fail_reason,
                 retry_count, next_retry_at, created_at, updated_at)
            VALUES
                (#{refundId}, #{orderId}, #{paymentId}, #{reason}, #{status}, #{externalRefundId}, #{failReason},
                 #{retryCount}, #{nextRetryAt}, #{createdAt}, #{updatedAt})
            """)
    int insertRefundIgnore(SeckillPos.RefundRecordPo po);

    @Update("""
            UPDATE seckill_refund_record SET next_retry_at = #{leaseUntil}
            WHERE payment_id = #{paymentId} AND status = 'REFUNDING' AND next_retry_at <= #{now}
            """)
    int claimRefund(@Param("paymentId") String paymentId, @Param("now") Instant now, @Param("leaseUntil") Instant leaseUntil);

    @Select("SELECT * FROM seckill_refund_record WHERE payment_id = #{paymentId}")
    SeckillPos.RefundRecordPo selectRefundByPaymentId(@Param("paymentId") String paymentId);

    @Select("SELECT * FROM seckill_refund_record WHERE order_id = #{orderId}")
    List<SeckillPos.RefundRecordPo> selectRefundsByOrderId(@Param("orderId") long orderId);

    @Select("SELECT * FROM seckill_refund_record WHERE status = 'REFUNDING' AND next_retry_at <= #{now} LIMIT #{limit}")
    List<SeckillPos.RefundRecordPo> selectRefundingDue(@Param("now") Instant now, @Param("limit") int limit);

    @Select("SELECT * FROM seckill_refund_record WHERE status = 'REFUNDING' AND created_at <= #{createdBefore} LIMIT #{limit}")
    List<SeckillPos.RefundRecordPo> selectRefundingOlderThan(@Param("createdBefore") Instant createdBefore, @Param("limit") int limit);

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
                 expected_detail, actual_detail, resolution_status, resolved_at, created_at)
            VALUES
                (#{diffId}, #{batchKey}, #{domain}, #{diffType}, #{severity}, #{campaignId}, #{skuId}, #{orderId}, #{paymentId},
                 #{expectedDetail}, #{actualDetail}, #{resolutionStatus}, #{resolvedAt}, #{createdAt})
            """)
    int insertDiffIgnore(SeckillPos.ReconciliationDiffPo po);

    @Select("SELECT * FROM seckill_reconciliation_diff WHERE domain = #{domain}")
    List<SeckillPos.ReconciliationDiffPo> selectDiffsByDomain(@Param("domain") String domain);

    @Select("SELECT * FROM seckill_reconciliation_diff WHERE resolution_status = 'OPEN'")
    List<SeckillPos.ReconciliationDiffPo> selectOpenDiffs();

    @Select("SELECT * FROM seckill_reconciliation_diff")
    List<SeckillPos.ReconciliationDiffPo> selectAllDiffs();
}
