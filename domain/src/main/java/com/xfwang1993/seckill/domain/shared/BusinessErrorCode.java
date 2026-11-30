package com.xfwang1993.seckill.domain.shared;

/**
 * Unified 18 business error codes aligned with specs/001-seckill/spec.md §7.
 */
public enum BusinessErrorCode {

    UNAUTHENTICATED(false, "请先登录后再参与抢购"),
    INVALID_PARAMETER(false, "请求参数有误，请检查后重试"),
    ACTIVITY_NOT_FOUND(false, "活动不存在"),
    ACTIVITY_CANCELED(false, "活动已取消，去看看其他活动吧"),
    ACTIVITY_NOT_STARTED(true, "活动还没开始，请开抢后再试"),
    ACTIVITY_ENDED(false, "活动已结束，下次早点来哦"),
    SKU_NOT_IN_ACTIVITY(false, "该商品不在本场活动中"),
    OUT_OF_STOCK(false, "手慢了，商品已抢光"),
    PURCHASE_LIMIT_EXCEEDED(false, "每人限购 1 件，您已购买过该商品"),
    DUPLICATE_REQUEST(false, "您已提交过抢购，请勿重复提交"),
    TOO_MANY_REQUESTS(true, "操作太频繁了，请稍后再试"),
    SYSTEM_BUSY(true, "活动太火爆了，请稍后再试"),
    ORDER_NOT_FOUND(false, "订单不存在"),
    TICKET_NOT_FOUND(false, "未找到抢购记录"),
    FORBIDDEN(false, "无权查看该订单"),
    INVALID_STATE(false, "当前状态不允许该操作"),
    PAYMENT_UNAVAILABLE(true, "支付暂时不可用，请稍后重试"),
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
