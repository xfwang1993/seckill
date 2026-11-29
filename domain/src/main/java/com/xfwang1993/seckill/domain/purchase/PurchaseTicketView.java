package com.xfwang1993.seckill.domain.purchase;

import com.xfwang1993.seckill.domain.order.OrderStatus;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;

import java.time.Instant;
import java.util.Objects;

/**
 * Domain view of a purchase ticket aligned with {@code data-model.md} §2.3 (no standalone DB table).
 */
public record PurchaseTicketView(
        String ticketId,
        String userId,
        long campaignId,
        String skuId,
        TicketStatus status,
        Long orderId,
        String paymentId,
        OrderStatus orderStatus,
        BusinessErrorCode failCode,
        String failMessage,
        Instant createdAt,
        Instant finalizedAt
) {

    public PurchaseTicketView {
        if (ticketId == null || ticketId.isBlank()) {
            throw new IllegalArgumentException("ticketId must not be blank");
        }
        if (userId == null || userId.isBlank()) {
            throw new IllegalArgumentException("userId must not be blank");
        }
        if (campaignId <= 0) {
            throw new IllegalArgumentException("campaignId must be positive");
        }
        if (skuId == null || skuId.isBlank()) {
            throw new IllegalArgumentException("skuId must not be blank");
        }
        Objects.requireNonNull(status, "status must not be null");
        Objects.requireNonNull(createdAt, "createdAt must not be null");
    }

    public static PurchaseTicketView queued(long ticketId, String userId, long campaignId, String skuId, Instant createdAt) {
        return new PurchaseTicketView(
                Long.toString(ticketId), userId, campaignId, skuId,
                TicketStatus.QUEUED, null, null, null, null, null, createdAt, null
        );
    }

    public static PurchaseTicketView succeeded(
            long ticketId,
            String userId,
            long campaignId,
            String skuId,
            long orderId,
            String paymentId,
            OrderStatus orderStatus,
            Instant createdAt,
            Instant finalizedAt) {
        return new PurchaseTicketView(
                Long.toString(ticketId), userId, campaignId, skuId,
                TicketStatus.SUCCEEDED, orderId, paymentId, orderStatus,
                null, null, createdAt, finalizedAt
        );
    }

    public static PurchaseTicketView failed(
            String ticketId,
            String userId,
            long campaignId,
            String skuId,
            BusinessErrorCode failCode,
            String failMessage,
            Instant createdAt,
            Instant finalizedAt) {
        Objects.requireNonNull(failCode, "failCode must not be null");
        String msg = (failMessage == null || failMessage.isBlank()) ? failCode.defaultMessage() : failMessage;
        return new PurchaseTicketView(
                ticketId, userId, campaignId, skuId,
                TicketStatus.FAILED, null, null, null, failCode, msg, createdAt, finalizedAt
        );
    }
}
