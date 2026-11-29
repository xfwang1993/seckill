package com.xfwang1993.seckill.api.common;

import org.springframework.http.converter.ByteArrayHttpMessageConverter;
import org.springframework.http.converter.json.JacksonJsonHttpMessageConverter;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.test.web.servlet.setup.StandaloneMockMvcBuilder;
import tools.jackson.databind.json.JsonMapper;

public final class ApiTestSupport {
    private ApiTestSupport() { }

    public static JsonMapper mapper() {
        JsonMapper.Builder builder = JsonMapper.builder();
        new ApiJsonConfiguration().apiJsonTypes().customize(builder);
        return builder.build();
    }

    public static StandaloneMockMvcBuilder http(Object controller) {
        return MockMvcBuilders.standaloneSetup(controller)
                .setControllerAdvice(new GlobalExceptionHandler())
                .setMessageConverters(new ByteArrayHttpMessageConverter(), new JacksonJsonHttpMessageConverter(mapper()))
                .addFilters(new MdcTraceFilter());
    }
}
