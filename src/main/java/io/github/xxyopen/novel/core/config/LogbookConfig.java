package io.github.xxyopen.novel.core.config;

import io.github.xxyopen.novel.core.constant.ApiRouterConsts;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.MediaType;
import org.zalando.logbook.Logbook;

import static org.zalando.logbook.core.Conditions.*;

/**
 * Logbook 配置
 *
 * @author xiongxiaoyang
 * @date 2024/9/13
 */
@Configuration
public class LogbookConfig {

    @Bean
    public Logbook logbook() {
        return Logbook.builder()
            .condition(exclude(
                // 忽略 OPTIONS 请求
                requestWithMethod("OPTIONS"),
                // 忽略 /actuator 以及其子路径（Spring Boot Actuator 提供的端点）的请求
                requestTo("/actuator/**"),
                // 忽略 Swagger 文档路径
                requestTo("/swagger-ui/**"),
                requestTo("/v3/api-docs/**"),
                // 忽略二进制文件请求
                contentType("application/octet-stream"),
                // 忽略文件上传请求
                contentType("multipart/form-data"),
                // 忽略 AI 接口与 SSE 流式响应，避免 Logbook 缓冲拦截分块输出
                requestTo(ApiRouterConsts.API_AUTHOR_AI_URL_PREFIX + "/**"),
                contentType(MediaType.TEXT_EVENT_STREAM_VALUE)
            ))
            .build();
    }

}
