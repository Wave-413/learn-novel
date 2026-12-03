package io.github.xxyopen.novel.dto.req;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.Data;

/**
 * 作家后台 AI 缩写请求 DTO
 *
 * @author xiongxiaoyang
 * @date 2026/12/03
 */
@Data
public class AiCondenseReqDto {

    @Schema(description = "待缩写文本", requiredMode = Schema.RequiredMode.REQUIRED)
    @NotBlank(message = "待缩写文本不能为空")
    private String text;

    @Schema(description = "缩写比例（10-95，表示缩写为原长度的百分比）", requiredMode = Schema.RequiredMode.REQUIRED)
    @NotNull(message = "缩写比例不能为空")
    @Min(value = 10, message = "缩写比例不能低于10%")
    @Max(value = 95, message = "缩写比例不能高于95%")
    private Integer ratio;

}
