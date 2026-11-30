package com.xfwang1993.seckill.domain.campaign;

/**
 * Derived campaign status computed dynamically from {@code canceled} flag and server time {@code [startTime, endTime)} (BR-2).
 */
public enum CampaignStatus {
    NOT_STARTED,
    IN_PROGRESS,
    ENDED,
    CANCELED
}
