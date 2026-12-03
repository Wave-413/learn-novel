package io.github.xxyopen.novel.core.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * 作家后台 AI 助手配置属性
 *
 * @author xiongxiaoyang
 * @date 2026/12/03
 */
@Data
@ConfigurationProperties(prefix = "novel.ai")
public class AiProperties {

    /**
     * 单用户时间窗口内最大 AI 调用次数
     */
    private int rateLimitPerMinute = 10;

    /**
     * 限流滑动窗口长度（秒）
     */
    private int rateLimitWindowSeconds = 60;

    /**
     * 单用户每日最大 AI 调用额度
     */
    private int dailyQuotaLimit = 50;

    /**
     * 单次输入最大字符数
     */
    private int maxInputLength = 4000;

    /**
     * 续写自动拼接的前文上下文最大字符数
     */
    private int contextMaxChars = 1500;

    /**
     * SSE 流式连接超时时间（毫秒）
     */
    private long sseTimeoutMs = 120000L;

}
