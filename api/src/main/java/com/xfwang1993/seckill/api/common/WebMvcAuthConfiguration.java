package com.xfwang1993.seckill.api.common;

import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

import java.util.Objects;

/**
 * Registers C-end Cookie auth and Ops platform auth interceptors on their exact OpenAPI paths.
 */
public final class WebMvcAuthConfiguration implements WebMvcConfigurer {

    private final AuthInterceptor authInterceptor;
    private final OpsAuthInterceptor opsAuthInterceptor;

    public WebMvcAuthConfiguration(AuthInterceptor authInterceptor, OpsAuthInterceptor opsAuthInterceptor) {
        this.authInterceptor = Objects.requireNonNull(authInterceptor);
        this.opsAuthInterceptor = Objects.requireNonNull(opsAuthInterceptor);
    }

    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        registry.addInterceptor(authInterceptor)
                .addPathPatterns(
                        "/api/v1/campaigns/*/purchases",
                        "/api/v1/purchase-tickets/**",
                        "/api/v1/orders",
                        "/api/v1/orders/**"
                );
        registry.addInterceptor(opsAuthInterceptor)
                .addPathPatterns("/api/v1/ops/**");
    }
}
