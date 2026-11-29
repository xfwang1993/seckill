package com.xfwang1993.seckill.domain.shared;

import java.util.Objects;

/**
 * Purchase business key ({@code userId × campaignId × skuId}) governing per-user active purchase limit
 * and idempotent duplicate detection (BR-7, BR-13).
 */
public record BusinessKey(String userId, long campaignId, String skuId) {

    public BusinessKey {
        if (userId == null || userId.isBlank()) {
            throw DomainException.invalidParameter("userId", "用户标识不能为空");
        }
        if (campaignId <= 0) {
            throw DomainException.invalidParameter("campaignId", "活动 ID 必须为正整数");
        }
        if (skuId == null || skuId.isBlank() || skuId.length() > 64) {
            throw DomainException.invalidParameter("skuId", "SKU ID 长度须为 1..64");
        }
    }

    /**
     * Redis Cluster hash-tagged business key colocated with {@code seckill:rl:{userId}}.
     */
    public String redisBusinessKey() {
        return "seckill:bk:{" + userId + "}:" + campaignId + ":" + skuId;
    }

    public String redisRateLimitKey() {
        return "seckill:rl:{" + userId + "}";
    }

    public String compositeKey() {
        return userId + "|" + campaignId + "|" + skuId;
    }

    public static String stockRedisKey(long campaignId, String skuId) {
        Objects.requireNonNull(skuId, "skuId must not be null");
        return "seckill:stock:{" + campaignId + ":" + skuId + "}";
    }

    public static String reservationRedisKey(long campaignId, String skuId) {
        Objects.requireNonNull(skuId, "skuId must not be null");
        return "seckill:resv:{" + campaignId + ":" + skuId + "}";
    }

    public static String restoredSetRedisKey(long campaignId, String skuId) {
        Objects.requireNonNull(skuId, "skuId must not be null");
        return "seckill:restored:{" + campaignId + ":" + skuId + "}";
    }

    public static String winningTicketRedisKey(long ticketId) {
        return "seckill:ticket:{" + ticketId + "}";
    }
}
