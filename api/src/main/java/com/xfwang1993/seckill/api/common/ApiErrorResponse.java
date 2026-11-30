package com.xfwang1993.seckill.api.common;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.xfwang1993.seckill.domain.shared.FieldViolation;

import java.util.List;

/**
 * Standardized API error response body matching {@code ErrorResponse} in {@code contracts/http-api.yaml} (T134).
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record ApiErrorResponse(
        String code,
        String message,
        boolean retryable,
        List<FieldViolation> details,
        String currentState,
        String traceId
) {
    public static ApiErrorResponse of(
            String code,
            String message,
            boolean retryable,
            List<FieldViolation> details,
            String currentState,
            String traceId) {
        return new ApiErrorResponse(
                code,
                message,
                retryable,
                details == null || details.isEmpty() ? null : details,
                currentState,
                traceId == null ? "" : traceId
        );
    }
}
