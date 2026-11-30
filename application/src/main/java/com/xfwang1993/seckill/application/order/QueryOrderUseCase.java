package com.xfwang1993.seckill.application.order;

import com.xfwang1993.seckill.application.port.ReadRoutingPort;
import com.xfwang1993.seckill.domain.order.SeckillOrder;
import com.xfwang1993.seckill.domain.order.SeckillOrderRepository;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;

import java.math.BigInteger;
import java.util.List;
import java.util.Objects;

/**
 * Use cases for C-end order list pagination and order detail query (US8, FR-8, AC-15, AC-26, T117).
 */
public final class QueryOrderUseCase {

    public static final int FIXED_PAGE_SIZE = 20;

    private final SeckillOrderRepository orderRepository;
    private final ReadRoutingPort readRoutingPort;

    public QueryOrderUseCase(SeckillOrderRepository orderRepository) {
        this(orderRepository, ReadRoutingPort.DIRECT);
    }

    public QueryOrderUseCase(SeckillOrderRepository orderRepository, ReadRoutingPort readRoutingPort) {
        this.orderRepository = Objects.requireNonNull(orderRepository);
        this.readRoutingPort = readRoutingPort == null ? ReadRoutingPort.DIRECT : readRoutingPort;
    }

    public record OrderPage(int page, int pageSize, long total, List<SeckillOrder> items) {
    }

    public record OrderItems(long total, List<SeckillOrder> items) { }

    public OrderPage listUserOrders(String userId, int page) {
        var items = listUserOrders(userId, BigInteger.valueOf(page));
        return new OrderPage(page, FIXED_PAGE_SIZE, items.total(), items.items());
    }

    public OrderItems listUserOrders(String userId, BigInteger page) {
        if (userId == null || userId.isBlank()) {
            throw new DomainException(BusinessErrorCode.UNAUTHENTICATED);
        }
        if (page == null || page.signum() <= 0) {
            throw DomainException.invalidParameter("page", "页码必须为大于等于 1 的整数");
        }
        return readRoutingPort.executeReadOnlyFallbackEligible(() -> {
            long total = orderRepository.countByUserId(userId);
            // Compare before conversion or multiplication. Even pages beyond BIGINT return the real total.
            long lastPage = total == 0 ? 0 : 1 + (total - 1) / FIXED_PAGE_SIZE;
            if (page.compareTo(BigInteger.valueOf(lastPage)) > 0) {
                return new OrderItems(total, List.of());
            }
            long offset = (page.longValueExact() - 1) * FIXED_PAGE_SIZE;
            return new OrderItems(total, orderRepository.findPageByUserId(userId, offset, FIXED_PAGE_SIZE));
        });
    }

    public SeckillOrder getOrderDetail(String userId, long orderId) {
        if (userId == null || userId.isBlank()) {
            throw new DomainException(BusinessErrorCode.UNAUTHENTICATED);
        }
        if (orderId <= 0) {
            throw DomainException.invalidParameter("orderId", "订单 ID 必须为正整数");
        }
        SeckillOrder order = readRoutingPort.executeReadOnlyFallbackEligible(() -> orderRepository.findById(orderId))
                .orElseThrow(() -> new DomainException(BusinessErrorCode.ORDER_NOT_FOUND));
        order.requireOwnedBy(userId);
        return order;
    }
}
