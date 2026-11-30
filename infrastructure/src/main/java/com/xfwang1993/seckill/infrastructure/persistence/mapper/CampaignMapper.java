package com.xfwang1993.seckill.infrastructure.persistence.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.xfwang1993.seckill.infrastructure.persistence.po.SeckillPos;
import org.apache.ibatis.annotations.Delete;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.Instant;
import java.util.List;

/**
 * MyBatis-Plus mapper for {@code seckill_campaign} and {@code seckill_campaign_sku}.
 * Stock mutations execute pure primary-key record locks ({@code X,REC_NOT_GAP}) with zero secondary indexes.
 */
@Mapper
public interface CampaignMapper extends BaseMapper<SeckillPos.CampaignPo> {

    @Select("SELECT * FROM seckill_campaign WHERE idempotency_key = #{idempotencyKey} LIMIT 1")
    SeckillPos.CampaignPo selectByIdempotencyKey(@Param("idempotencyKey") String idempotencyKey);

    @Select("SELECT COUNT(1) FROM seckill_campaign WHERE campaign_id = #{campaignId}")
    long existsCampaignById(@Param("campaignId") long campaignId);

    @Update("""
            UPDATE seckill_campaign
               SET name = #{name},
                   start_time = #{startTime},
                   end_time = #{endTime},
                   version = version + 1,
                   updated_at = #{updatedAt}
             WHERE campaign_id = #{campaignId}
               AND canceled = 0
               AND version = #{expectedVersion}
               AND start_time > #{lockCutoff}
               AND #{startTime} >= #{lockCutoff}
               AND (#{enforceDbClock} = 0 OR (start_time > UTC_TIMESTAMP(3) + INTERVAL 5 MINUTE
                    AND #{startTime} >= UTC_TIMESTAMP(3) + INTERVAL 5 MINUTE))
            """)
    int updateGuarded(
            @Param("campaignId") long campaignId,
            @Param("name") String name,
            @Param("startTime") Instant startTime,
            @Param("endTime") Instant endTime,
            @Param("updatedAt") Instant updatedAt,
            @Param("expectedVersion") long expectedVersion,
            @Param("lockCutoff") Instant lockCutoff,
            @Param("enforceDbClock") boolean enforceDbClock);

    @Update("""
            UPDATE seckill_campaign
               SET canceled = 1,
                   canceled_at = #{canceledAt},
                   version = version + 1,
                   updated_at = #{canceledAt}
             WHERE campaign_id = #{campaignId}
               AND canceled = 0
               AND version = #{expectedVersion}
               AND start_time > #{lockCutoff}
               AND (#{enforceDbClock} = 0 OR start_time > UTC_TIMESTAMP(3) + INTERVAL 5 MINUTE)
            """)
    int cancelGuarded(
            @Param("campaignId") long campaignId,
            @Param("canceledAt") Instant canceledAt,
            @Param("expectedVersion") long expectedVersion,
            @Param("lockCutoff") Instant lockCutoff,
            @Param("enforceDbClock") boolean enforceDbClock);

    @Select("SELECT * FROM seckill_campaign WHERE canceled = 0 AND end_time > #{now} ORDER BY start_time ASC, campaign_id ASC")
    List<SeckillPos.CampaignPo> selectVisibleForCend(@Param("now") Instant now);

    @Select("SELECT * FROM seckill_campaign WHERE canceled = 0 AND end_time > #{now} AND start_time <= #{startCutoff}")
    List<SeckillPos.CampaignPo> selectPrewarmCandidates(@Param("now") Instant now, @Param("startCutoff") Instant startCutoff);

    @Select("SELECT * FROM seckill_campaign WHERE canceled = 0 AND end_time <= #{endedBefore} ORDER BY campaign_id ASC")
    List<SeckillPos.CampaignPo> selectEndedBefore(@Param("endedBefore") Instant endedBefore);

    @Select("SELECT * FROM seckill_campaign WHERE canceled = 0 AND end_time <= #{endedBefore} AND campaign_id > #{afterCampaignId} ORDER BY campaign_id ASC LIMIT #{limit}")
    List<SeckillPos.CampaignPo> selectEndedBeforePaged(
            @Param("endedBefore") Instant endedBefore,
            @Param("afterCampaignId") long afterCampaignId,
            @Param("limit") int limit);

    @Select("SELECT * FROM seckill_campaign WHERE canceled = 0 AND end_time >= #{endedAfter} ORDER BY campaign_id ASC")
    List<SeckillPos.CampaignPo> selectActiveOrEndedSince(@Param("endedAfter") Instant endedAfter);

    @Insert("""
            INSERT INTO seckill_campaign_sku
                (campaign_id, sku_id, activity_price, per_user_limit, total_stock, remaining_stock,
                 pending_stock, sold_stock, external_deducted_stock, version)
            VALUES
                (#{campaignId}, #{skuId}, #{activityPrice}, #{perUserLimit}, #{totalStock}, #{remainingStock},
                 #{pendingStock}, #{soldStock}, #{externalDeductedStock}, #{version})
            """)
    int insertSku(SeckillPos.CampaignSkuPo sku);

    @Delete("DELETE FROM seckill_campaign_sku WHERE campaign_id = #{campaignId}")
    int deleteSkusByCampaignId(@Param("campaignId") long campaignId);

    @Select("SELECT * FROM seckill_campaign_sku WHERE campaign_id = #{campaignId} ORDER BY sku_id ASC")
    List<SeckillPos.CampaignSkuPo> selectSkusByCampaignId(@Param("campaignId") long campaignId);

    @Select("SELECT * FROM seckill_campaign_sku WHERE campaign_id = #{campaignId} AND sku_id = #{skuId}")
    SeckillPos.CampaignSkuPo selectSku(@Param("campaignId") long campaignId, @Param("skuId") String skuId);

    @Update("""
            UPDATE seckill_campaign_sku
               SET remaining_stock = remaining_stock - 1,
                   pending_stock = pending_stock + 1,
                   version = version + 1
             WHERE campaign_id = #{campaignId}
               AND sku_id = #{skuId}
               AND remaining_stock >= 1
            """)
    int deductOneStock(@Param("campaignId") long campaignId, @Param("skuId") String skuId);

    @Update("""
            UPDATE seckill_campaign_sku
               SET pending_stock = pending_stock - 1,
                   sold_stock = sold_stock + 1,
                   version = version + 1
             WHERE campaign_id = #{campaignId}
               AND sku_id = #{skuId}
               AND pending_stock >= 1
            """)
    int confirmPaidStock(@Param("campaignId") long campaignId, @Param("skuId") String skuId);

    @Update("""
            UPDATE seckill_campaign_sku
               SET remaining_stock = remaining_stock + 1,
                   pending_stock = pending_stock - 1,
                   version = version + 1
             WHERE campaign_id = #{campaignId}
               AND sku_id = #{skuId}
               AND pending_stock >= 1
            """)
    int restoreOneStock(@Param("campaignId") long campaignId, @Param("skuId") String skuId);

    @Update("""
            UPDATE seckill_campaign_sku
               SET external_deducted_stock = external_deducted_stock + 1,
                   version = version + 1
             WHERE campaign_id = #{campaignId}
               AND sku_id = #{skuId}
               AND external_deducted_stock < sold_stock
               AND external_deducted_stock < total_stock
            """)
    int incrementExternalDeductedStock(@Param("campaignId") long campaignId, @Param("skuId") String skuId);

    @Update("""
            UPDATE seckill_campaign_sku
               SET version = version + 1
             WHERE campaign_id = #{campaignId}
               AND sku_id = #{skuId}
            """)
    int lockSkuRow(@Param("campaignId") long campaignId, @Param("skuId") String skuId);
}
