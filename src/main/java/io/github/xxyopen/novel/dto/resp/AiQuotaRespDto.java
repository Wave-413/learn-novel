package io.github.xxyopen.novel.dto.resp;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 作家后台 AI 额度与限流状态响应 DTO
 *
 * @author xiongxiaoyang
 * @date 2026/12/03
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class AiQuotaRespDto {

    @Schema(description = "每日总调用额度")
    private Integer dailyLimit;

    @Schema(description = "今日已使用次数")
    private Integer dailyUsed;

    @Schema(description = "今日剩余次数")
    private Integer dailyRemaining;

    @Schema(description = "滑动窗口内允许的最大调用次数")
    private Integer rateLimitPerMinute;

    @Schema(description = "滑动窗口时长（秒）")
    private Integer rateLimitWindowSeconds;

}
