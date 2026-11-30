package com.xfwang1993.seckill.application.port;

import com.xfwang1993.seckill.domain.audit.AuditEvent;

import java.time.Duration;
import java.time.Instant;

/**
 * Outbound port for delayed RocketMQ self-produce/self-consume async triggers and batch audit events
 * (backed by {@code seckill_order} sparse state scan when MQ is unavailable).
 */
public interface OrderAsyncEventPort {

    void publishPaymentCreate(long orderId, Duration delay);

    void publishChannelDeduct(long orderId, long campaignId, String skuId, Instant paidAt, Duration delay);

    void publishRedisSync(long orderId, long campaignId, String skuId, Duration delay);

    void publishAuditEvent(AuditEvent event);
}
