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
     * Special delimiter/hash-tag characters ({@code %}, {@code {}, {@code }}, {@code :}, {@code |}) are percent-encoded
     * so normal identifiers remain byte-identical to legacy keys while arbitrary legal identifiers never collide
     * or trigger Redis Cluster {@code CROSSSLOT}.
     */
    public String redisBusinessKey() {
        return "seckill:bk:{" + encodeComponent(userId) + "}:" + campaignId + ":" + encodeComponent(skuId);
    }

    public String redisRateLimitKey() {
        return "seckill:rl:{" + encodeComponent(userId) + "}";
    }

    public String compositeKey() {
        return encodeComponent(userId) + "|" + campaignId + "|" + encodeComponent(skuId);
    }

    public static String stockRedisKey(long campaignId, String skuId) {
        Objects.requireNonNull(skuId, "skuId must not be null");
        return "seckill:stock:{" + campaignId + ":" + encodeComponent(skuId) + "}";
    }

    public static String reservationRedisKey(long campaignId, String skuId) {
        Objects.requireNonNull(skuId, "skuId must not be null");
        return "seckill:resv:{" + campaignId + ":" + encodeComponent(skuId) + "}";
    }

    public static String restoredSetRedisKey(long campaignId, String skuId) {
        Objects.requireNonNull(skuId, "skuId must not be null");
        return "seckill:restored:{" + campaignId + ":" + encodeComponent(skuId) + "}";
    }

    public static String winningTicketRedisKey(long ticketId) {
        return "seckill:ticket:{" + ticketId + "}";
    }

    public static String encodeComponent(String raw) {
        Objects.requireNonNull(raw, "component must not be null");
        StringBuilder sb = null;
        for (int i = 0; i < raw.length(); i++) {
            char c = raw.charAt(i);
            String escaped = switch (c) {
                case '%' -> "%25";
                case '{' -> "%7B";
                case '}' -> "%7D";
                case ':' -> "%3A";
                case '|' -> "%7C";
                default -> null;
            };
            if (escaped != null) {
                if (sb == null) {
                    sb = new StringBuilder(raw.length() + 16);
                    sb.append(raw, 0, i);
                }
                sb.append(escaped);
            } else if (sb != null) {
                sb.append(c);
            }
        }
        return sb == null ? raw : sb.toString();
    }

    public static String decodeComponent(String encoded) {
        Objects.requireNonNull(encoded, "encoded component must not be null");
        int pct = encoded.indexOf('%');
        if (pct < 0) {
            return encoded;
        }
        StringBuilder sb = new StringBuilder(encoded.length());
        int i = 0;
        while (i < encoded.length()) {
            char c = encoded.charAt(i);
            if (c == '%' && i + 2 < encoded.length()) {
                String hex = encoded.substring(i + 1, i + 3);
                char decoded = switch (hex) {
                    case "25" -> '%';
                    case "7B", "7b" -> '{';
                    case "7D", "7d" -> '}';
                    case "3A", "3a" -> ':';
                    case "7C", "7c" -> '|';
                    default -> 0;
                };
                if (decoded != 0) {
                    sb.append(decoded);
                    i += 3;
                    continue;
                }
            }
            sb.append(c);
            i++;
        }
        return sb.toString();
    }
}
