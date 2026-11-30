package com.xfwang1993.seckill.api.order;

import com.xfwang1993.seckill.api.common.ApiId;
import com.xfwang1993.seckill.api.common.AuthInterceptor;
import com.xfwang1993.seckill.api.common.UtcMillis;
import com.xfwang1993.seckill.application.order.CancelOrderUseCase;
import com.xfwang1993.seckill.application.order.GetOrCreatePaymentUseCase;
import com.xfwang1993.seckill.application.order.QueryOrderUseCase;
import com.xfwang1993.seckill.domain.order.CancelReason;
import com.xfwang1993.seckill.domain.order.OrderStatus;
import com.xfwang1993.seckill.domain.order.RefundStatus;
import com.xfwang1993.seckill.domain.order.SeckillOrder;
import com.xfwang1993.seckill.domain.shared.DomainException;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigInteger;
import java.time.Instant;
import java.util.List;

@RestController
@RequestMapping("/api/v1/orders")
public final class OrderController {
    private final QueryOrderUseCase query;
    private final GetOrCreatePaymentUseCase payments;
    private final CancelOrderUseCase cancel;

    public OrderController(QueryOrderUseCase query, GetOrCreatePaymentUseCase payments, CancelOrderUseCase cancel) {
        this.query = query;
        this.payments = payments;
        this.cancel = cancel;
    }

    public record OrderDetail(String orderId, String campaignId, String skuId, int quantity, String activityPrice,
                              String paymentId, OrderStatus status, @UtcMillis Instant createdAt, @UtcMillis Instant payExpireTime,
                              @UtcMillis Instant paidAt, String paidAmount, CancelReason cancelReason,
                              @UtcMillis Instant canceledAt, RefundStatus refundStatus) {
        static OrderDetail from(SeckillOrder order) {
            return new OrderDetail(Long.toString(order.orderId()), Long.toString(order.campaignId()), order.skuId(),
                    order.quantity(), order.activityPrice().toPlainString(), order.paymentId(), order.status(),
                    order.createdAt(), order.payExpireTime(), order.paidAt(),
                    order.paidAmount() == null ? null : order.paidAmount().toPlainString(),
                    order.cancelReason(), order.canceledAt(), order.refundStatus());
        }
    }

    public record OrderPageResponse(BigInteger page, int pageSize, long total, List<OrderDetail> items) { }
    public record OrderPaymentResponse(String orderId, String paymentId, @UtcMillis Instant payExpireTime) { }

    @GetMapping
    public OrderPageResponse list(@RequestParam(required = false) BigInteger page, HttpServletRequest request) {
        if (page == null && request.getParameter("page") != null) {
            throw DomainException.invalidParameter("page", "页码必须为大于等于 1 的整数");
        }
        BigInteger pageNumber = page == null ? BigInteger.ONE : page;
        var result = query.listUserOrders(AuthInterceptor.requireUserId(request), pageNumber);
        return new OrderPageResponse(pageNumber, QueryOrderUseCase.FIXED_PAGE_SIZE, result.total(),
                result.items().stream().map(OrderDetail::from).toList());
    }

    @GetMapping("/{orderId}")
    public OrderDetail detail(@PathVariable String orderId, HttpServletRequest request) {
        return OrderDetail.from(query.getOrderDetail(AuthInterceptor.requireUserId(request), ApiId.parse(orderId, "orderId")));
    }

    @PostMapping("/{orderId}/payment")
    public OrderPaymentResponse payment(@PathVariable String orderId, HttpServletRequest request) {
        var info = payments.execute(AuthInterceptor.requireUserId(request), ApiId.parse(orderId, "orderId"));
        return new OrderPaymentResponse(Long.toString(info.orderId()), info.paymentId(), info.payExpireTime());
    }

    @PostMapping("/{orderId}/cancel")
    public OrderDetail cancel(@PathVariable String orderId, HttpServletRequest request) {
        return OrderDetail.from(cancel.cancelByUser(AuthInterceptor.requireUserId(request), ApiId.parse(orderId, "orderId")));
    }
}
