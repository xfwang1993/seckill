package com.xfwang1993.seckill.api.common;

import com.xfwang1993.seckill.application.port.AuthPort;
import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.application.reconciliation.ReconcileInternalInventoryUseCase;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.servlet.HandlerInterceptor;

import java.time.Instant;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * C-end Cookie authentication interceptor (T012, T104, T114, FR-5.1, AC-26).
 * Missing/invalid Cookie -> {@code UNAUTHENTICATED} (401); external Auth outage -> Fail-Closed {@code SYSTEM_BUSY} (503).
 */
public final class AuthInterceptor implements HandlerInterceptor {

    public static final String ATTR_USER_ID = "seckill.authenticatedUserId";
    private static final Pattern PURCHASE_CAMPAIGN_PATH = Pattern.compile("^/api/v1/campaigns/([1-9][0-9]{0,18})/purchases$");

    private final AuthPort authPort;
    private final PurchaseMetricsPort metricsPort;

    public AuthInterceptor(AuthPort authPort) {
        this(authPort, null);
    }

    @Autowired
    public AuthInterceptor(AuthPort authPort, PurchaseMetricsPort metricsPort) {
        this.authPort = Objects.requireNonNull(authPort);
        this.metricsPort = metricsPort;
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        boolean isPurchaseSubmit = IngressOverloadFilter.isPurchaseSubmitRoute(request);
        String cookieHeader = request.getHeader("Cookie");
        if (cookieHeader == null || cookieHeader.isBlank()) {
            recordPurchaseRejection(isPurchaseSubmit, "UNAUTHENTICATED");
            throw new DomainException(BusinessErrorCode.UNAUTHENTICATED);
        }
        AuthPort.AuthResult result;
        try {
            result = authPort.verifyCookie(cookieHeader);
        } catch (DomainException ex) {
            if (isPurchaseSubmit && (ex.errorCode() == BusinessErrorCode.SYSTEM_BUSY
                    || ex.errorCode() == BusinessErrorCode.DEPENDENCY_UNAVAILABLE)) {
                recordAuthOutageFault(request);
                recordPurchaseRejection(true, ex.errorCode().name());
            } else if (isPurchaseSubmit) {
                recordPurchaseRejection(true, ex.errorCode().name());
            }
            throw ex;
        } catch (RuntimeException ex) {
            if (isPurchaseSubmit) {
                recordAuthOutageFault(request);
                recordPurchaseRejection(true, BusinessErrorCode.SYSTEM_BUSY.name());
            }
            throw new DomainException(BusinessErrorCode.SYSTEM_BUSY, BusinessErrorCode.SYSTEM_BUSY.defaultMessage(), ex);
        }
        if (result == null || !result.valid() || result.userId() == null || result.userId().isBlank()) {
            recordPurchaseRejection(isPurchaseSubmit, "UNAUTHENTICATED");
            throw new DomainException(BusinessErrorCode.UNAUTHENTICATED);
        }
        request.setAttribute(ATTR_USER_ID, result.userId());
        return true;
    }

    private void recordPurchaseRejection(boolean isPurchaseSubmit, String reason) {
        if (isPurchaseSubmit && metricsPort != null) {
            metricsPort.recordPurchaseRequest("rejected", reason);
        }
    }

    private void recordAuthOutageFault(HttpServletRequest request) {
        if (metricsPort == null || request == null || request.getRequestURI() == null) {
            return;
        }
        Matcher m = PURCHASE_CAMPAIGN_PATH.matcher(request.getRequestURI());
        if (m.matches()) {
            try {
                long campaignId = Long.parseLong(m.group(1));
                metricsPort.recordLocalFaultRejection(
                        campaignId, ReconcileInternalInventoryUseCase.CAMPAIGN_SCOPE_SKU_MARKER, Instant.now());
            } catch (NumberFormatException ignored) {
                // Ignore non-long campaign IDs.
            }
        }
    }

    public static String requireUserId(HttpServletRequest request) {
        Object attr = request.getAttribute(ATTR_USER_ID);
        if (attr instanceof String userId && !userId.isBlank()) {
            return userId;
        }
        throw new DomainException(BusinessErrorCode.UNAUTHENTICATED);
    }
}
