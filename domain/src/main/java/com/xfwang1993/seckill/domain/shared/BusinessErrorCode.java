package com.xfwang1993.seckill.domain.shared;

/**
 * Unified 18 business error codes aligned with specs/001-seckill/spec.md §7.
 */
public enum BusinessErrorCode {

    UNAUTHENTICATED(false, "请先登录后再操作"),
    INVALID_PARAMETER(false, "请求参数不合法"),
    ACTIVITY_NOT_FOUND(false, "活动不存在"),
    ACTIVITY_CANCELED(false, "活动已取消"),
    ACTIVITY_NOT_STARTED(false, "活动尚未开始"),
    ACTIVITY_ENDED(false, "活动已结束"),
    SKU_NOT_IN_ACTIVITY(false, "该商品未参与本场活动"),
    OUT_OF_STOCK(false, "商品已售罄"),
    PURCHASE_LIMIT_EXCEEDED(false, "已达本场活动该商品限购上限"),
    DUPLICATE_REQUEST(false, "您已提交过抢购请求，已返回原记录"),
    TOO_MANY_REQUESTS(true, "请求过于频繁，请稍后再试"),
    SYSTEM_BUSY(true, "活动太火爆，请稍后再试"),
    ORDER_NOT_FOUND(false, "订单不存在"),
    TICKET_NOT_FOUND(false, "抢购凭证不存在"),
    FORBIDDEN(false, "无权执行该操作"),
    INVALID_STATE(false, "当前状态不允许执行此操作"),
    PAYMENT_UNAVAILABLE(true, "支付服务暂不可用，请稍后重试"),
    DEPENDENCY_UNAVAILABLE(true, "依赖服务暂不可用，请稍后重试");

    private final boolean retryable;
    private final String defaultMessage;

    BusinessErrorCode(boolean retryable, String defaultMessage) {
        this.retryable = retryable;
        this.defaultMessage = defaultMessage;
    }

    public boolean isRetryable() {
        return retryable;
    }

    public String defaultMessage() {
        return defaultMessage;
    }
}
