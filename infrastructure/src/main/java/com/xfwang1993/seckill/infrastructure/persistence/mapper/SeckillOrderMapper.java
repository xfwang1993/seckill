package com.xfwang1993.seckill.infrastructure.persistence.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.xfwang1993.seckill.infrastructure.persistence.po.SeckillPos;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

/**
 * MyBatis-Plus mapper for {@code seckill_order} with CAS transitions and sparse async scan queries.
 */
@Mapper
public interface SeckillOrderMapper extends BaseMapper<SeckillPos.SeckillOrderPo> {

    @Select("SELECT * FROM seckill_order WHERE ticket_id = #{ticketId}")
    SeckillPos.SeckillOrderPo selectByTicketId(@Param("ticketId") long ticketId);

    @Select("SELECT * FROM seckill_order WHERE user_id = #{userId} AND campaign_id = #{campaignId} AND sku_id = #{skuId} AND active_key = 0")
    SeckillPos.SeckillOrderPo selectActiveByBizKey(
            @Param("userId") String userId,
            @Param("campaignId") long campaignId,
            @Param("skuId") String skuId);

    @Select("SELECT * FROM seckill_order WHERE payment_id = #{paymentId} LIMIT 1")
    SeckillPos.SeckillOrderPo selectByPaymentId(@Param("paymentId") String paymentId);

    @Select("SELECT * FROM seckill_order WHERE user_id = #{userId} ORDER BY created_at DESC, order_id DESC LIMIT #{limit} OFFSET #{offset}")
    List<SeckillPos.SeckillOrderPo> selectPageByUserId(
            @Param("userId") String userId,
            @Param("offset") long offset,
            @Param("limit") int limit);

    @Select("SELECT COUNT(1) FROM seckill_order WHERE user_id = #{userId}")
    long countByUserId(@Param("userId") String userId);

    @Update("""
            UPDATE seckill_order
               SET payment_id = COALESCE(payment_id, #{paymentId}),
                   payment_created_at = #{paymentCreatedAt},
                   pay_expire_time = #{payExpireTime},
                   payment_sync_state = 'CREATED',
                   payment_rpc_ambiguous = 0,
                   version = version + 1,
                   updated_at = #{updatedAt}
             WHERE order_id = #{orderId}
               AND payment_created_at IS NULL
               AND (
                     (status = 'PENDING_PAYMENT' AND payment_id IS NULL AND #{paymentCreatedAt} < pay_expire_time)
                  OR (status = 'PAID' AND payment_id = #{paymentId})
                   )
            """)
    int markPaymentCreated(
            @Param("orderId") long orderId,
            @Param("paymentId") String paymentId,
            @Param("paymentCreatedAt") Instant paymentCreatedAt,
            @Param("payExpireTime") Instant payExpireTime,
            @Param("updatedAt") Instant updatedAt);

    @Update("""
            UPDATE seckill_order SET payment_rpc_ambiguous = 1, version = version + 1, updated_at = #{updatedAt}
             WHERE order_id = #{orderId} AND status = 'PENDING_PAYMENT' AND payment_id IS NULL
               AND payment_sync_state = 'PENDING' AND pay_expire_time > #{updatedAt}
            """)
    int markPaymentRpcAmbiguous(@Param("orderId") long orderId, @Param("updatedAt") Instant updatedAt);

    @Update("UPDATE seckill_order SET payment_sync_state = 'ABANDONED', version = version + 1, updated_at = #{updatedAt} WHERE order_id = #{orderId} AND payment_sync_state = 'PENDING'")
    int markPaymentSyncAbandoned(@Param("orderId") long orderId, @Param("updatedAt") Instant updatedAt);

    @Update("""
            UPDATE seckill_order
               SET status = 'PAID',
                   payment_id = #{paymentId},
                   paid_at = #{paidAt},
                   paid_event_time = #{paidEventTime},
                   paid_amount = #{paidAmount},
                   payment_sync_state = CASE
                       WHEN payment_created_at IS NULL AND payment_rpc_ambiguous = 1 THEN 'PENDING'
                       ELSE 'CREATED'
                   END,
                   payment_rpc_ambiguous = 0,
                   channel_deduct_status = 'PENDING',
                   version = version + 1,
                   updated_at = #{updatedAt}
             WHERE order_id = #{orderId}
               AND status = 'PENDING_PAYMENT'
            """)
    int casTransitionToPaid(
            @Param("orderId") long orderId,
            @Param("paymentId") String paymentId,
            @Param("paidAt") Instant paidAt,
            @Param("paidEventTime") Instant paidEventTime,
            @Param("paidAmount") BigDecimal paidAmount,
            @Param("updatedAt") Instant updatedAt);

    @Update("""
            UPDATE seckill_order
               SET status = 'CANCELED',
                   cancel_reason = #{cancelReason},
                   canceled_at = #{canceledAt},
                   active_key = order_id,
                   redis_synced = 0,
                   payment_sync_state = CASE WHEN payment_id IS NULL THEN 'ABANDONED' ELSE payment_sync_state END,
                   version = version + 1,
                   updated_at = #{updatedAt}
             WHERE order_id = #{orderId}
               AND status = 'PENDING_PAYMENT'
               AND (#{cancelReason} != 'TIMEOUT' OR (pay_expire_time <= #{canceledAt}
                    AND (#{verifiedVersion,jdbcType=BIGINT} IS NULL OR version = #{verifiedVersion,jdbcType=BIGINT})))
            """)
    int casTransitionToCanceled(
            @Param("orderId") long orderId,
            @Param("cancelReason") String cancelReason,
            @Param("canceledAt") Instant canceledAt,
            @Param("verifiedVersion") Long verifiedVersion,
            @Param("updatedAt") Instant updatedAt);

    @Update("UPDATE seckill_order SET channel_deduct_status = 'SUCCEEDED', version = version + 1, updated_at = #{updatedAt} WHERE order_id = #{orderId} AND channel_deduct_status = 'PENDING'")
    int casMarkChannelDeductSucceeded(@Param("orderId") long orderId, @Param("updatedAt") Instant updatedAt);

    @Update("UPDATE seckill_order SET channel_deduct_status = 'PENDING', version = version + 1, updated_at = #{updatedAt} WHERE order_id = #{orderId} AND status = 'PAID' AND channel_deduct_status = 'NONE'")
    int forceMarkChannelDeductPending(@Param("orderId") long orderId, @Param("updatedAt") Instant updatedAt);

    @Update("UPDATE seckill_order SET redis_synced = 1, version = version + 1, updated_at = #{updatedAt} WHERE order_id = #{orderId}")
    int markRedisSynced(@Param("orderId") long orderId, @Param("updatedAt") Instant updatedAt);

    @Update("UPDATE seckill_order SET refund_status = #{refundStatus}, version = version + 1, updated_at = #{updatedAt} WHERE order_id = #{orderId}")
    int updateRefundStatus(@Param("orderId") long orderId, @Param("refundStatus") String refundStatus, @Param("updatedAt") Instant updatedAt);

    @Update("UPDATE seckill_order SET updated_at = #{updatedAt} WHERE order_id = #{orderId}")
    int touchUpdatedAt(@Param("orderId") long orderId, @Param("updatedAt") Instant updatedAt);

    @Select("""
            <script>
            SELECT * FROM seckill_order WHERE status = 'PENDING_PAYMENT' AND pay_expire_time &lt;= #{cutoff}
            <if test="afterExpiry != null">
              AND (pay_expire_time > #{afterExpiry} OR (pay_expire_time = #{afterExpiry} AND order_id > #{afterOrderId}))
            </if>
            ORDER BY pay_expire_time, order_id LIMIT #{limit}
            </script>
            """)
    List<SeckillPos.SeckillOrderPo> selectExpiredPending(@Param("cutoff") Instant cutoff, @Param("afterExpiry") Instant afterExpiry,
            @Param("afterOrderId") long afterOrderId, @Param("limit") int limit);

    @Select("SELECT COUNT(1) FROM seckill_order WHERE status = 'PENDING_PAYMENT' AND pay_expire_time <= #{cutoff}")
    long countExpiredPending(@Param("cutoff") Instant cutoff);

    @Select("SELECT * FROM seckill_order WHERE payment_sync_state = 'PENDING' AND updated_at <= #{updatedBefore} ORDER BY updated_at ASC, order_id ASC LIMIT #{limit}")
    List<SeckillPos.SeckillOrderPo> selectPendingPaymentSync(@Param("updatedBefore") Instant updatedBefore, @Param("limit") int limit);

    @Select("""
            <script>
            SELECT * FROM seckill_order WHERE payment_sync_state = 'PENDING' AND updated_at &lt;= #{updatedBefore}
            <if test="afterUpdatedAt != null">
              AND (updated_at > #{afterUpdatedAt} OR (updated_at = #{afterUpdatedAt} AND order_id > #{afterOrderId}))
            </if>
            ORDER BY updated_at ASC, order_id ASC LIMIT #{limit}
            </script>
            """)
    List<SeckillPos.SeckillOrderPo> selectPendingPaymentSyncPaged(
            @Param("updatedBefore") Instant updatedBefore,
            @Param("afterUpdatedAt") Instant afterUpdatedAt,
            @Param("afterOrderId") long afterOrderId,
            @Param("limit") int limit);

    @Select("SELECT COUNT(1) FROM seckill_order WHERE payment_sync_state = 'PENDING' AND updated_at <= #{updatedBefore}")
    long countPendingPaymentSync(@Param("updatedBefore") Instant updatedBefore);

    @Select("SELECT * FROM seckill_order WHERE channel_deduct_status = 'PENDING' AND updated_at <= #{updatedBefore} ORDER BY updated_at ASC, order_id ASC LIMIT #{limit}")
    List<SeckillPos.SeckillOrderPo> selectPendingChannelDeduct(@Param("updatedBefore") Instant updatedBefore, @Param("limit") int limit);

    @Select("""
            <script>
            SELECT * FROM seckill_order WHERE channel_deduct_status = 'PENDING' AND updated_at &lt;= #{updatedBefore}
            <if test="afterUpdatedAt != null">
              AND (updated_at > #{afterUpdatedAt} OR (updated_at = #{afterUpdatedAt} AND order_id > #{afterOrderId}))
            </if>
            ORDER BY updated_at ASC, order_id ASC LIMIT #{limit}
            </script>
            """)
    List<SeckillPos.SeckillOrderPo> selectPendingChannelDeductPaged(
            @Param("updatedBefore") Instant updatedBefore,
            @Param("afterUpdatedAt") Instant afterUpdatedAt,
            @Param("afterOrderId") long afterOrderId,
            @Param("limit") int limit);

    @Select("SELECT COUNT(1) FROM seckill_order WHERE channel_deduct_status = 'PENDING' AND updated_at <= #{updatedBefore}")
    long countPendingChannelDeduct(@Param("updatedBefore") Instant updatedBefore);

    @Select("SELECT * FROM seckill_order WHERE status = 'CANCELED' AND redis_synced = 0 AND updated_at <= #{updatedBefore} ORDER BY updated_at ASC, order_id ASC LIMIT #{limit}")
    List<SeckillPos.SeckillOrderPo> selectUnsyncedCanceled(@Param("updatedBefore") Instant updatedBefore, @Param("limit") int limit);

    @Select("""
            <script>
            SELECT * FROM seckill_order WHERE status = 'CANCELED' AND redis_synced = 0 AND updated_at &lt;= #{updatedBefore}
            <if test="afterUpdatedAt != null">
              AND (updated_at > #{afterUpdatedAt} OR (updated_at = #{afterUpdatedAt} AND order_id > #{afterOrderId}))
            </if>
            ORDER BY updated_at ASC, order_id ASC LIMIT #{limit}
            </script>
            """)
    List<SeckillPos.SeckillOrderPo> selectUnsyncedCanceledPaged(
            @Param("updatedBefore") Instant updatedBefore,
            @Param("afterUpdatedAt") Instant afterUpdatedAt,
            @Param("afterOrderId") long afterOrderId,
            @Param("limit") int limit);

    @Select("SELECT COUNT(1) FROM seckill_order WHERE status = 'CANCELED' AND redis_synced = 0 AND updated_at <= #{updatedBefore}")
    long countUnsyncedCanceled(@Param("updatedBefore") Instant updatedBefore);

    @Select("SELECT * FROM seckill_order WHERE status = 'CANCELED' AND payment_id IS NOT NULL AND canceled_at BETWEEN #{from} AND #{to} ORDER BY canceled_at ASC, order_id ASC LIMIT #{limit}")
    List<SeckillPos.SeckillOrderPo> selectCanceledWithPaymentBetween(@Param("from") Instant from, @Param("to") Instant to, @Param("limit") int limit);

    @Select("""
            <script>
            SELECT * FROM seckill_order
             WHERE status = 'CANCELED' AND payment_id IS NOT NULL AND canceled_at BETWEEN #{from} AND #{to}
            <if test="afterCanceledAt != null">
              AND (canceled_at > #{afterCanceledAt} OR (canceled_at = #{afterCanceledAt} AND order_id > #{afterOrderId}))
            </if>
            ORDER BY canceled_at ASC, order_id ASC LIMIT #{limit}
            </script>
            """)
    List<SeckillPos.SeckillOrderPo> selectCanceledWithPaymentBetweenPaged(
            @Param("from") Instant from,
            @Param("to") Instant to,
            @Param("afterCanceledAt") Instant afterCanceledAt,
            @Param("afterOrderId") long afterOrderId,
            @Param("limit") int limit);

    @Select("SELECT * FROM seckill_order WHERE status = 'PAID' AND channel_deduct_status = 'NONE' ORDER BY order_id ASC LIMIT #{limit}")
    List<SeckillPos.SeckillOrderPo> selectPaidWithNoneChannelDeduct(@Param("limit") int limit);

    @Select("SELECT * FROM seckill_order WHERE status = 'PAID' AND channel_deduct_status = 'NONE' AND order_id > #{afterOrderId} ORDER BY order_id ASC LIMIT #{limit}")
    List<SeckillPos.SeckillOrderPo> selectPaidWithNoneChannelDeductPaged(
            @Param("afterOrderId") long afterOrderId,
            @Param("limit") int limit);

    @Select("""
            SELECT * FROM seckill_order
            WHERE status = 'PAID' AND paid_at BETWEEN #{start} AND #{end}
              AND campaign_id = COALESCE(#{campaignId,jdbcType=BIGINT}, campaign_id)
            ORDER BY paid_at ASC, order_id ASC
            """)
    List<SeckillPos.SeckillOrderPo> selectPaidBetween(@Param("campaignId") Long campaignId,
            @Param("start") Instant start, @Param("end") Instant end);

    @Select("""
            <script>
            SELECT * FROM seckill_order
            WHERE status = 'PAID' AND paid_at BETWEEN #{start} AND #{end}
              AND campaign_id = COALESCE(#{campaignId,jdbcType=BIGINT}, campaign_id)
            <if test="afterPaidAt != null">
              AND (paid_at > #{afterPaidAt} OR (paid_at = #{afterPaidAt} AND order_id > #{afterOrderId}))
            </if>
            ORDER BY paid_at ASC, order_id ASC LIMIT #{limit}
            </script>
            """)
    List<SeckillPos.SeckillOrderPo> selectPaidBetweenPaged(
            @Param("campaignId") Long campaignId,
            @Param("start") Instant start,
            @Param("end") Instant end,
            @Param("afterPaidAt") Instant afterPaidAt,
            @Param("afterOrderId") long afterOrderId,
            @Param("limit") int limit);

    @Select("SELECT * FROM seckill_order WHERE campaign_id = #{campaignId}")
    List<SeckillPos.SeckillOrderPo> selectByCampaignId(@Param("campaignId") long campaignId);

    @Select("SELECT * FROM seckill_order WHERE campaign_id = #{campaignId} AND sku_id = #{skuId}")
    List<SeckillPos.SeckillOrderPo> selectByCampaignAndSku(@Param("campaignId") long campaignId, @Param("skuId") String skuId);

    @Select("SELECT * FROM seckill_order WHERE campaign_id = #{campaignId} AND sku_id = #{skuId} AND active_key = 0")
    List<SeckillPos.SeckillOrderPo> selectActiveByCampaignAndSku(@Param("campaignId") long campaignId, @Param("skuId") String skuId);

    @Select("SELECT COUNT(1) FROM seckill_order WHERE campaign_id = #{campaignId} AND sku_id = #{skuId} AND status = #{status}")
    long countByCampaignSkuAndStatus(@Param("campaignId") long campaignId, @Param("skuId") String skuId, @Param("status") String status);

    @Select("SELECT COUNT(1) FROM seckill_order WHERE campaign_id = #{campaignId} AND sku_id = #{skuId} AND channel_deduct_status = #{deductStatus}")
    long countByCampaignSkuAndChannelDeduct(@Param("campaignId") long campaignId, @Param("skuId") String skuId, @Param("deductStatus") String deductStatus);
}
