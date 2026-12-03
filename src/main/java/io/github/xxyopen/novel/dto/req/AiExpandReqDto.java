package io.github.xxyopen.novel.dto.req;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.Data;

/**
 * 作家后台 AI 扩写请求 DTO
 *
 * @author xiongxiaoyang
 * @date 2026/12/03
 */
@Data
public class AiExpandReqDto {

    @Schema(description = "待扩写文本", requiredMode = Schema.RequiredMode.REQUIRED)
    @NotBlank(message = "待扩写文本不能为空")
    private String text;

    @Schema(description = "扩写比例（110-300，表示扩写为原长度的百分比）", requiredMode = Schema.RequiredMode.REQUIRED)
    @NotNull(message = "扩写比例不能为空")
    @Min(value = 110, message = "扩写比例不能低于110%")
    @Max(value = 300, message = "扩写比例不能高于300%")
    private Double ratio;

}
