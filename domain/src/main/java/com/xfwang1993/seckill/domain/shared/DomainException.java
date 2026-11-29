package com.xfwang1993.seckill.domain.shared;

import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Domain exception carrying a stable {@link BusinessErrorCode} and optional structured details.
 */
public class DomainException extends RuntimeException {

    private final BusinessErrorCode errorCode;
    private final List<FieldViolation> details;
    private final String currentState;

    public DomainException(BusinessErrorCode errorCode) {
        this(errorCode, errorCode.defaultMessage(), List.of(), null, null);
    }

    public DomainException(BusinessErrorCode errorCode, String message) {
        this(errorCode, message, List.of(), null, null);
    }

    public DomainException(BusinessErrorCode errorCode, String message, List<FieldViolation> details) {
        this(errorCode, message, details, null, null);
    }

    public DomainException(BusinessErrorCode errorCode, String message, String currentState) {
        this(errorCode, message, List.of(), currentState, null);
    }

    public DomainException(BusinessErrorCode errorCode, String message, Throwable cause) {
        this(errorCode, message, List.of(), null, cause);
    }

    public DomainException(
            BusinessErrorCode errorCode,
            String message,
            List<FieldViolation> details,
            String currentState,
            Throwable cause) {
        super(message != null && !message.isBlank() ? message : Objects.requireNonNull(errorCode).defaultMessage(), cause);
        this.errorCode = Objects.requireNonNull(errorCode, "errorCode must not be null");
        this.details = details == null ? List.of() : Collections.unmodifiableList(List.copyOf(details));
        this.currentState = currentState;
    }

    public BusinessErrorCode errorCode() {
        return errorCode;
    }

    public List<FieldViolation> details() {
        return details;
    }

    public String currentState() {
        return currentState;
    }

    public static DomainException invalidParameter(String field, String reason) {
        return new DomainException(
                BusinessErrorCode.INVALID_PARAMETER,
                reason,
                List.of(new FieldViolation(field, reason))
        );
    }

    public static DomainException invalidParameters(List<FieldViolation> violations) {
        return new DomainException(
                BusinessErrorCode.INVALID_PARAMETER,
                BusinessErrorCode.INVALID_PARAMETER.defaultMessage(),
                violations
        );
    }

    public static DomainException invalidState(String message, String currentState) {
        return new DomainException(BusinessErrorCode.INVALID_STATE, message, currentState);
    }
}
