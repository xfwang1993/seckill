package com.xfwang1993.seckill.infrastructure.standalone;

import com.xfwang1993.seckill.application.port.AuthPort;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Default standalone {@link AuthPort} adapter parsing {@code uid=<userId>} or {@code SESSION=<userId>} cookies
 * when external auth gRPC is not enabled.
 */
public final class StandaloneAuthAdapter implements AuthPort {

    private final AtomicBoolean unavailable = new AtomicBoolean(false);

    public void setUnavailable(boolean unavailable) {
        this.unavailable.set(unavailable);
    }

    @Override
    public AuthResult verifyCookie(String cookieHeader) {
        if (unavailable.get()) {
            throw new DomainException(BusinessErrorCode.SYSTEM_BUSY, "认证服务暂不可用");
        }
        if (cookieHeader == null || cookieHeader.isBlank()) {
            return AuthResult.rejected("EMPTY_COOKIE");
        }
        String[] segments = cookieHeader.split(";");
        for (String seg : segments) {
            String trimmed = seg.trim();
            if (trimmed.startsWith("uid=") || trimmed.startsWith("SESSION=")) {
                String value = trimmed.substring(trimmed.indexOf('=') + 1).trim();
                if (!value.isEmpty() && !"invalid".equalsIgnoreCase(value)) {
                    return AuthResult.authenticated(value);
                }
            }
        }
        return AuthResult.rejected("INVALID_SESSION");
    }
}
