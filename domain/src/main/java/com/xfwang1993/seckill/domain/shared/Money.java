package com.xfwang1993.seckill.domain.shared;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Positive monetary amount with at most 2 decimal places (FR-1.6, C-10).
 */
public final class Money {

    private static final Pattern DECIMAL_STRING_PATTERN = Pattern.compile("^[0-9]+(\\.[0-9]{1,2})?$");

    private final BigDecimal amount;

    private Money(BigDecimal amount) {
        this.amount = amount.setScale(2, RoundingMode.UNNECESSARY);
    }

    /**
     * Parses and validates a decimal string representing an activity price (strictly > 0.00, scale <= 2).
     */
    public static Money parse(String raw, String fieldName) {
        if (raw == null || raw.isBlank()) {
            throw DomainException.invalidParameter(fieldName, "活动价不能为空");
        }
        String trimmed = raw.trim();
        if (!DECIMAL_STRING_PATTERN.matcher(trimmed).matches()) {
            throw DomainException.invalidParameter(fieldName, "活动价必须为正数且小数位最多 2 位");
        }
        return of(new BigDecimal(trimmed), fieldName);
    }

    /**
     * Validates a {@link BigDecimal} activity price (strictly > 0.00, scale <= 2).
     */
    public static Money of(BigDecimal value, String fieldName) {
        if (value == null) {
            throw DomainException.invalidParameter(fieldName, "活动价不能为空");
        }
        if (value.compareTo(BigDecimal.ZERO) <= 0) {
            throw DomainException.invalidParameter(fieldName, "活动价必须大于 0");
        }
        BigDecimal stripped = value.stripTrailingZeros();
        if (stripped.scale() > 2) {
            throw DomainException.invalidParameter(fieldName, "活动价小数位最多 2 位");
        }
        if (stripped.precision() - stripped.scale() > 10) {
            throw DomainException.invalidParameter(fieldName, "活动价超出 DECIMAL(12,2) 范围");
        }
        return new Money(value.setScale(2, RoundingMode.UNNECESSARY));
    }

    public static Money ofUnchecked(BigDecimal value) {
        return of(value, "activityPrice");
    }

    public BigDecimal amount() {
        return amount;
    }

    public String toPlainString() {
        return amount.toPlainString();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof Money other)) {
            return false;
        }
        return amount.compareTo(other.amount) == 0;
    }

    @Override
    public int hashCode() {
        return Objects.hash(amount.stripTrailingZeros());
    }

    @Override
    public String toString() {
        return toPlainString();
    }
}
