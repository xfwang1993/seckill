package com.xfwang1993.seckill.api.common;

import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;
import com.xfwang1993.seckill.domain.shared.FieldViolation;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.validation.ConstraintViolationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.MessageSourceResolvable;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.validation.FieldError;
import org.springframework.validation.method.ParameterValidationResult;
import org.springframework.web.HttpMediaTypeNotSupportedException;
import org.springframework.web.HttpRequestMethodNotSupportedException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingRequestHeaderException;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.HandlerMethodValidationException;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.web.servlet.resource.NoResourceFoundException;
import tools.jackson.core.JacksonException;

import java.io.IOException;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Global HTTP exception translator mapping all 18 {@link BusinessErrorCode} values, standard Spring MVC 4xx
 * client errors (T134), and transient DB failures (T109) to {@link ApiErrorResponse} without leaking stack traces
 * or SQL, while accurately attributing purchase-submit validation rejections in metrics (T114).
 */
@RestControllerAdvice
public final class GlobalExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    private final PurchaseMetricsPort metricsPort;

    public GlobalExceptionHandler() {
        this((PurchaseMetricsPort) null);
    }

    public GlobalExceptionHandler(PurchaseMetricsPort metricsPort) {
        this.metricsPort = metricsPort;
    }

    @Autowired
    public GlobalExceptionHandler(ObjectProvider<PurchaseMetricsPort> metricsProvider) {
        this(metricsProvider == null ? null : metricsProvider.getIfAvailable());
    }

    @ExceptionHandler(DomainException.class)
    public ResponseEntity<ApiErrorResponse> handleDomainException(
            DomainException ex, HttpServletRequest request, HttpServletResponse response) throws IOException {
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
    public ResponseEntity<ApiErrorResponse> handleValidation(
            MethodArgumentNotValidException ex, HttpServletRequest request) {
        List<FieldViolation> details = ex.getBindingResult().getFieldErrors().stream()
                .map(GlobalExceptionHandler::toFieldViolation)
                .toList();
        recordPurchaseRejectIfApplicable(request, BusinessErrorCode.INVALID_PARAMETER.name());
        return badRequest(details, BusinessErrorCode.INVALID_PARAMETER.defaultMessage());
    }

    @ExceptionHandler(ConstraintViolationException.class)
    public ResponseEntity<ApiErrorResponse> handleConstraintViolation(
            ConstraintViolationException ex, HttpServletRequest request) {
        List<FieldViolation> details = ex.getConstraintViolations().stream()
                .map(v -> new FieldViolation(String.valueOf(v.getPropertyPath()), v.getMessage()))
                .toList();
        recordPurchaseRejectIfApplicable(request, BusinessErrorCode.INVALID_PARAMETER.name());
        return badRequest(details, BusinessErrorCode.INVALID_PARAMETER.defaultMessage());
    }

    @ExceptionHandler(HandlerMethodValidationException.class)
    public ResponseEntity<ApiErrorResponse> handleMethodValidation(
            HandlerMethodValidationException ex, HttpServletRequest request) {
        List<FieldViolation> details = new ArrayList<>();
        for (ParameterValidationResult result : ex.getParameterValidationResults()) {
            String paramName = result.getMethodParameter().getParameterName();
            if (paramName == null || paramName.isBlank()) {
                paramName = "arg" + result.getMethodParameter().getParameterIndex();
            }
            for (MessageSourceResolvable error : result.getResolvableErrors()) {
                String msg = error.getDefaultMessage();
                details.add(new FieldViolation(paramName, msg == null || msg.isBlank() ? "请求参数校验不通过" : msg));
            }
        }
        if (details.isEmpty()) {
            details.add(new FieldViolation("parameter", "请求参数校验不通过"));
        }
        recordPurchaseRejectIfApplicable(request, BusinessErrorCode.INVALID_PARAMETER.name());
        return badRequest(details, BusinessErrorCode.INVALID_PARAMETER.defaultMessage());
    }

    @ExceptionHandler({
            MethodArgumentTypeMismatchException.class,
            HttpMessageNotReadableException.class,
            MissingServletRequestParameterException.class,
            MissingRequestHeaderException.class
    })
    public ResponseEntity<ApiErrorResponse> handleTypeOrBodyMismatch(Exception ex, HttpServletRequest request) {
        String field = switch (ex) {
            case MethodArgumentTypeMismatchException mismatch -> mismatch.getName();
            case MissingServletRequestParameterException missing -> missing.getParameterName();
            case MissingRequestHeaderException missingHeader -> missingHeader.getHeaderName();
            case HttpMessageNotReadableException body when body.getCause() instanceof JacksonException json -> jsonField(json);
            default -> "request";
        };
        recordPurchaseRejectIfApplicable(request, BusinessErrorCode.INVALID_PARAMETER.name());
        return badRequest(List.of(new FieldViolation(field, "参数格式或类型不合法")),
                BusinessErrorCode.INVALID_PARAMETER.defaultMessage());
    }

    @ExceptionHandler(HttpRequestMethodNotSupportedException.class)
    public ResponseEntity<ApiErrorResponse> handleMethodNotSupported(HttpRequestMethodNotSupportedException ex) {
        return ResponseEntity.status(HttpStatus.METHOD_NOT_ALLOWED).body(ApiErrorResponse.of(
                BusinessErrorCode.INVALID_PARAMETER.name(),
                "不支持的请求方法: " + ex.getMethod(),
                false,
                null,
                null,
                currentTraceId()
        ));
    }

    @ExceptionHandler(HttpMediaTypeNotSupportedException.class)
    public ResponseEntity<ApiErrorResponse> handleMediaTypeNotSupported(
            HttpMediaTypeNotSupportedException ex, HttpServletRequest request) {
        recordPurchaseRejectIfApplicable(request, BusinessErrorCode.INVALID_PARAMETER.name());
        return ResponseEntity.status(HttpStatus.UNSUPPORTED_MEDIA_TYPE).body(ApiErrorResponse.of(
                BusinessErrorCode.INVALID_PARAMETER.name(),
                "不支持的请求媒体类型",
                false,
                null,
                null,
                currentTraceId()
        ));
    }

    @ExceptionHandler(NoResourceFoundException.class)
    public ResponseEntity<ApiErrorResponse> handleNoResourceFound(NoResourceFoundException ex) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND).body(ApiErrorResponse.of(
                BusinessErrorCode.INVALID_PARAMETER.name(),
                "请求的接口路径不存在",
                false,
                null,
                null,
                currentTraceId()
        ));
    }

    private void recordPurchaseRejectIfApplicable(HttpServletRequest request, String reason) {
        if (metricsPort != null && IngressOverloadFilter.isPurchaseSubmitRoute(request)) {
            metricsPort.recordPurchaseRequest("rejected", reason);
        }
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

    private static final Set<String> TRANSIENT_DB_CLASS_NAMES = Set.of(
            "org.springframework.dao.TransientDataAccessException",
            "org.springframework.dao.QueryTimeoutException",
            "org.springframework.dao.DataAccessResourceFailureException",
            "org.springframework.dao.RecoverableDataAccessException",
            "org.springframework.jdbc.CannotGetJdbcConnectionException",
            "org.springframework.transaction.CannotCreateTransactionException",
            "org.springframework.transaction.TransactionSystemException",
            "com.alibaba.druid.pool.GetConnectionTimeoutException",
            "com.alibaba.druid.pool.DataSourceClosedException",
            "com.alibaba.druid.pool.DataSourceDisableException"
    );

    private static final Set<Integer> TRANSIENT_MYSQL_ERROR_CODES = Set.of(
            1040, // ER_CON_COUNT_ERROR (too many connections)
            1205, // ER_LOCK_WAIT_TIMEOUT
            1213, // ER_LOCK_DEADLOCK
            2002, // CR_CONNECTION_ERROR
            2003, // CR_CONN_HOST_ERROR
            2006, // CR_SERVER_GONE_ERROR
            2013  // CR_SERVER_LOST
    );

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ApiErrorResponse> handleUnexpected(Exception ex, HttpServletRequest request) {
        if (isTransientDatabaseFailure(ex)) {
            String uri = request == null || request.getRequestURI() == null ? "" : request.getRequestURI();
            boolean opsOrInternal = uri.startsWith("/api/v1/ops") || uri.startsWith("/api/v1/internal");
            BusinessErrorCode code = opsOrInternal
                    ? BusinessErrorCode.DEPENDENCY_UNAVAILABLE
                    : BusinessErrorCode.SYSTEM_BUSY;
            log.warn("event=transient_database_unavailable uri={} errorCode={}", uri, code.name(), ex);
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(ApiErrorResponse.of(
                    code.name(),
                    code.defaultMessage(),
                    true,
                    null,
                    null,
                    currentTraceId()
            ));
        }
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

    static boolean isTransientDatabaseFailure(Throwable ex) {
        Throwable cursor = ex;
        int depth = 0;
        while (cursor != null && depth++ < 16) {
            if (cursor instanceof SQLTransientException
                    || cursor instanceof SQLRecoverableException
                    || cursor instanceof SQLNonTransientConnectionException) {
                return true;
            }
            if (cursor instanceof SQLException sqlEx) {
                String state = sqlEx.getSQLState();
                if (state != null && (state.startsWith("08") || state.startsWith("40")
                        || state.startsWith("HYT") || state.startsWith("57P"))) {
                    return true;
                }
                if (TRANSIENT_MYSQL_ERROR_CODES.contains(sqlEx.getErrorCode())) {
                    return true;
                }
            }
            for (Class<?> c = cursor.getClass(); c != null && c != Object.class; c = c.getSuperclass()) {
                if (TRANSIENT_DB_CLASS_NAMES.contains(c.getName())) {
                    return true;
                }
            }
            cursor = cursor.getCause();
        }
        return false;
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
