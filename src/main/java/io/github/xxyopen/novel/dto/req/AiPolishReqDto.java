package io.github.xxyopen.novel.dto.req;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotBlank;
import lombok.Data;

/**
 * 作家后台 AI 润色请求 DTO
 *
 * @author xiongxiaoyang
 * @date 2026/12/03
 */
@Data
public class AiPolishReqDto {

    @Schema(description = "待润色文本", requiredMode = Schema.RequiredMode.REQUIRED)
    @NotBlank(message = "待润色文本不能为空")
    private String text;

}
