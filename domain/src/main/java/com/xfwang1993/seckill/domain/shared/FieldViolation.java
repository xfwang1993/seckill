package com.xfwang1993.seckill.domain.shared;

import java.util.Objects;

/**
 * Structured field validation error item returned under {@link BusinessErrorCode#INVALID_PARAMETER}.
 */
public record FieldViolation(String field, String reason) {

    public FieldViolation {
        Objects.requireNonNull(field, "field must not be null");
        Objects.requireNonNull(reason, "reason must not be null");
    }
}
