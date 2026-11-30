package com.xfwang1993.seckill.api.purchase;

import com.xfwang1993.seckill.api.common.ApiId;
import com.xfwang1993.seckill.api.common.AuthInterceptor;
import com.xfwang1993.seckill.api.common.MdcTraceFilter;
import com.xfwang1993.seckill.api.common.UtcMillis;
import com.xfwang1993.seckill.application.purchase.QueryPurchaseResultUseCase;
import com.xfwang1993.seckill.application.purchase.SubmitPurchaseUseCase;
import com.xfwang1993.seckill.domain.order.OrderStatus;
import com.xfwang1993.seckill.domain.purchase.TicketStatus;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import org.slf4j.MDC;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.regex.Pattern;

@RestController
@RequestMapping("/api/v1")
public final class PurchaseController {
    private static final Pattern TICKET_ALPHABET = Pattern.compile("[A-Za-z0-9._-]+");
    private static final int MAX_STANDARD_TICKET_LENGTH = 256;
    private static final int MAX_LEGACY_FAILED_TICKET_LENGTH = 512;
    private final SubmitPurchaseUseCase submit;
    private final QueryPurchaseResultUseCase query;

    public PurchaseController(SubmitPurchaseUseCase submit, QueryPurchaseResultUseCase query) {
        this.submit = submit;
        this.query = query;
    }

    public record SubmitPurchaseRequest(@NotBlank @Size(max = 64) String skuId) { }
    public record SubmitPurchaseResponse(String ticketId, TicketStatus status, boolean duplicate, BusinessErrorCode code,
                                         String message, String orderId, String paymentId, OrderStatus orderStatus) { }
    public record PurchaseTicketResult(String ticketId, String campaignId, String skuId, TicketStatus status,
                                       String orderId, String paymentId, OrderStatus orderStatus, BusinessErrorCode failCode,
                                       String failMessage, @UtcMillis Instant createdAt, @UtcMillis Instant finalizedAt) { }

    @PostMapping("/campaigns/{campaignId}/purchases")
    public ResponseEntity<SubmitPurchaseResponse> submit(@PathVariable String campaignId,
            @Valid @RequestBody SubmitPurchaseRequest body, HttpServletRequest request) {
        var command = new SubmitPurchaseUseCase.Command(AuthInterceptor.requireUserId(request),
                ApiId.parse(campaignId, "campaignId"), body.skuId(), MDC.get(MdcTraceFilter.MDC_TRACE_ID));
        var result = submit.execute(command);
        var response = new SubmitPurchaseResponse(result.ticketId(), result.status(), result.duplicate(), result.code(),
                result.message(), stringId(result.orderId()), result.paymentId(), result.orderStatus());
        return ResponseEntity.status(result.status() == TicketStatus.QUEUED ? HttpStatus.ACCEPTED : HttpStatus.OK).body(response);
    }

    @GetMapping("/purchase-tickets/{ticketId}")
    public PurchaseTicketResult result(@PathVariable String ticketId, HttpServletRequest request) {
        // Previously issued legacy F1 signed tickets can exceed 256 characters for multibyte identifiers,
        // but must still be bounded to prevent unbounded path-parameter allocation (T134).
        int maxLen = ticketId.startsWith("F1.") ? MAX_LEGACY_FAILED_TICKET_LENGTH : MAX_STANDARD_TICKET_LENGTH;
        if (!TICKET_ALPHABET.matcher(ticketId).matches() || ticketId.length() > maxLen) {
            throw new DomainException(BusinessErrorCode.TICKET_NOT_FOUND);
        }
        var ticket = query.execute(AuthInterceptor.requireUserId(request), ticketId);
        return new PurchaseTicketResult(ticket.ticketId(), Long.toString(ticket.campaignId()), ticket.skuId(),
                ticket.status(), stringId(ticket.orderId()), ticket.paymentId(), ticket.orderStatus(), ticket.failCode(),
                ticket.failMessage(), ticket.createdAt(), ticket.finalizedAt());
    }

    private static String stringId(Long id) {
        return id == null ? null : id.toString();
    }
}
