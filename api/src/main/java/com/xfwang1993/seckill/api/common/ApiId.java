package com.xfwang1993.seckill.api.common;

import com.xfwang1993.seckill.domain.shared.DomainException;

import java.util.regex.Pattern;

public final class ApiId {
    private static final Pattern DECIMAL = Pattern.compile("[0-9]{1,20}");

    private ApiId() { }

    /** Read the positive signed BIGINT represented by a decimal string at the HTTP boundary. */
    public static long parse(String raw, String field) {
        if (raw != null && DECIMAL.matcher(raw).matches()) {
            try {
                long value = Long.parseLong(raw);
                if (value > 0) {
                    return value;
                }
            } catch (NumberFormatException ignored) {
                // A 20-digit decimal can exceed BIGINT.
            }
        }
        throw DomainException.invalidParameter(field, "ID 必须为范围内的正整数");
    }
}
