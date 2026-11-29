package com.xfwang1993.seckill.api.common;

import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;
import com.xfwang1993.seckill.domain.shared.FieldViolation;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.validation.ConstraintViolationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.validation.FieldError;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.HandlerMethodValidationException;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

import tools.jackson.core.JacksonException;

import java.io.IOException;
import java.util.List;

/**
 * Global HTTP exception translator mapping all 18 {@link BusinessErrorCode} values and Spring/Jakarta
 * parameter/type errors to {@link ApiErrorResponse} without leaking stack traces or SQL (T011, F13).
 */
@RestControllerAdvice
public final class GlobalExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    @ExceptionHandler(DomainException.class)
    public ResponseEntity<ApiErrorResponse> handleDomainException(DomainException ex, HttpServletResponse response) throws IOException {
        BusinessErrorCode code = ex.errorCode();
        HttpStatus status = mapStatus(code);
        if (code == BusinessErrorCode.TOO_MANY_REQUESTS) {
            IngressOverloadFilter.writeStaticJson(response, status.value(), IngressOverloadFilter.staticTooManyRequestsBytes());
            return null;
        }
        if (status.is5xxServerError()) {
            log.warn("event=domain_dependency_error errorCode={} message={}", code.name(), ex.getMessage());
        }
        return ResponseEntity.status(status).body(ApiErrorResponse.of(
                code.name(),
                ex.getMessage(),
                code.isRetryable(),
                ex.details(),
                ex.currentState(),
                currentTraceId()
        ));
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<ApiErrorResponse> handleValidation(MethodArgumentNotValidException ex) {
        List<FieldViolation> details = ex.getBindingResult().getFieldErrors().stream()
                .map(GlobalExceptionHandler::toFieldViolation)
                .toList();
        return badRequest(details, BusinessErrorCode.INVALID_PARAMETER.defaultMessage());
    }

    @ExceptionHandler(ConstraintViolationException.class)
    public ResponseEntity<ApiErrorResponse> handleConstraintViolation(ConstraintViolationException ex) {
        List<FieldViolation> details = ex.getConstraintViolations().stream()
                .map(v -> new FieldViolation(String.valueOf(v.getPropertyPath()), v.getMessage()))
                .toList();
        return badRequest(details, BusinessErrorCode.INVALID_PARAMETER.defaultMessage());
    }

    @ExceptionHandler(HandlerMethodValidationException.class)
    public ResponseEntity<ApiErrorResponse> handleMethodValidation(HandlerMethodValidationException ex) {
        return badRequest(List.of(new FieldViolation("parameter", "请求参数校验不通过")),
                BusinessErrorCode.INVALID_PARAMETER.defaultMessage());
    }

    @ExceptionHandler({
            MethodArgumentTypeMismatchException.class,
            HttpMessageNotReadableException.class,
            MissingServletRequestParameterException.class
    })
    public ResponseEntity<ApiErrorResponse> handleTypeOrBodyMismatch(Exception ex) {
        String field = switch (ex) {
            case MethodArgumentTypeMismatchException mismatch -> mismatch.getName();
            case MissingServletRequestParameterException missing -> missing.getParameterName();
            case HttpMessageNotReadableException body when body.getCause() instanceof JacksonException json -> jsonField(json);
            default -> "request";
        };
        return badRequest(List.of(new FieldViolation(field, "参数格式或类型不合法")),
                BusinessErrorCode.INVALID_PARAMETER.defaultMessage());
    }

    private static String jsonField(JacksonException exception) {
        StringBuilder path = new StringBuilder();
        for (var segment : exception.getPath()) {
            if (segment.getPropertyName() != null) {
                if (!path.isEmpty()) {
                    path.append('.');
                }
                path.append(segment.getPropertyName());
            } else if (segment.getIndex() >= 0) {
                path.append('[').append(segment.getIndex()).append(']');
            }
        }
        return path.isEmpty() ? "request" : path.toString();
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ApiErrorResponse> handleUnexpected(Exception ex) {
        log.error("event=unhandled_http_error errorCode=INTERNAL_ERROR", ex);
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(ApiErrorResponse.of(
                BusinessErrorCode.SYSTEM_BUSY.name(),
                "系统处理异常，请稍后重试",
                true,
                null,
                null,
                currentTraceId()
        ));
    }

    private ResponseEntity<ApiErrorResponse> badRequest(List<FieldViolation> details, String message) {
        return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(ApiErrorResponse.of(
                BusinessErrorCode.INVALID_PARAMETER.name(),
                message,
                false,
                details,
                null,
                currentTraceId()
        ));
    }

    private static FieldViolation toFieldViolation(FieldError err) {
        String msg = err.getDefaultMessage() == null ? "参数不合法" : err.getDefaultMessage();
        return new FieldViolation(err.getField(), msg);
    }

    static HttpStatus mapStatus(BusinessErrorCode code) {
        return switch (code) {
            case UNAUTHENTICATED -> HttpStatus.UNAUTHORIZED;
            case INVALID_PARAMETER -> HttpStatus.BAD_REQUEST;
            case FORBIDDEN -> HttpStatus.FORBIDDEN;
            case ACTIVITY_NOT_FOUND, SKU_NOT_IN_ACTIVITY, ORDER_NOT_FOUND, TICKET_NOT_FOUND -> HttpStatus.NOT_FOUND;
            case INVALID_STATE -> HttpStatus.CONFLICT;
            case ACTIVITY_CANCELED -> HttpStatus.GONE;
            case TOO_MANY_REQUESTS -> HttpStatus.TOO_MANY_REQUESTS;
            case SYSTEM_BUSY, PAYMENT_UNAVAILABLE, DEPENDENCY_UNAVAILABLE -> HttpStatus.SERVICE_UNAVAILABLE;
            default -> HttpStatus.BAD_REQUEST;
        };
    }

    private static String currentTraceId() {
        String id = MDC.get(MdcTraceFilter.MDC_TRACE_ID);
        return id == null ? "" : id;
    }
}
