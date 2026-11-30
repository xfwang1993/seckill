package com.xfwang1993.seckill.api.common;

import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.web.servlet.HandlerInterceptor;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

/** Checks the gateway credential forwarded after successful platform ops authorization. */
public final class OpsAuthInterceptor implements HandlerInterceptor {
    private static final String BEARER = "Bearer ";
    private final byte[] token;

    public OpsAuthInterceptor(String requiredToken) {
        if (requiredToken == null || requiredToken.isBlank()) {
            throw new IllegalArgumentException("An ops platform gateway token is required");
        }
        token = requiredToken.getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        String header = request.getHeader("Authorization");
        if (header == null || !header.regionMatches(true, 0, BEARER, 0, BEARER.length())
                || !MessageDigest.isEqual(token, header.substring(BEARER.length()).getBytes(StandardCharsets.UTF_8))) {
            throw new DomainException(BusinessErrorCode.FORBIDDEN, "需要运营平台权限");
        }
        return true;
    }
}
