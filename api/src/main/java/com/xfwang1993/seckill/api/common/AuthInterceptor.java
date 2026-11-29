package com.xfwang1993.seckill.api.common;

import com.xfwang1993.seckill.application.port.AuthPort;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.web.servlet.HandlerInterceptor;

import java.util.Objects;

/**
 * C-end Cookie authentication interceptor (T012, FR-5.1, AC-26).
 * Missing/invalid Cookie -> {@code UNAUTHENTICATED} (401); external Auth outage -> Fail-Closed {@code SYSTEM_BUSY} (503).
 */
public final class AuthInterceptor implements HandlerInterceptor {

    public static final String ATTR_USER_ID = "seckill.authenticatedUserId";

    private final AuthPort authPort;

    public AuthInterceptor(AuthPort authPort) {
        this.authPort = Objects.requireNonNull(authPort);
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        String cookieHeader = request.getHeader("Cookie");
        if (cookieHeader == null || cookieHeader.isBlank()) {
            throw new DomainException(BusinessErrorCode.UNAUTHENTICATED);
        }
        AuthPort.AuthResult result;
        try {
            result = authPort.verifyCookie(cookieHeader);
        } catch (DomainException ex) {
            throw ex;
        } catch (RuntimeException ex) {
            throw new DomainException(BusinessErrorCode.SYSTEM_BUSY, BusinessErrorCode.SYSTEM_BUSY.defaultMessage(), ex);
        }
        if (result == null || !result.valid() || result.userId() == null || result.userId().isBlank()) {
            throw new DomainException(BusinessErrorCode.UNAUTHENTICATED);
        }
        request.setAttribute(ATTR_USER_ID, result.userId());
        return true;
    }

    public static String requireUserId(HttpServletRequest request) {
        Object attr = request.getAttribute(ATTR_USER_ID);
        if (attr instanceof String userId && !userId.isBlank()) {
            return userId;
        }
        throw new DomainException(BusinessErrorCode.UNAUTHENTICATED);
    }
}
