package com.xfwang1993.seckill.application.port;

/**
 * Outbound port to the external authentication service (C-11, FR-5.1, 50k QPS ceiling).
 */
public interface AuthPort {

    record AuthResult(boolean valid, String userId, String rejectReason) {
        public static AuthResult authenticated(String userId) {
            return new AuthResult(true, userId, null);
        }

        public static AuthResult rejected(String reason) {
            return new AuthResult(false, null, reason);
        }
    }

    /**
     * Verifies the raw Cookie header. Must fail-closed with {@code SYSTEM_BUSY} when downstream is unavailable.
     */
    AuthResult verifyCookie(String cookieHeader);
}
