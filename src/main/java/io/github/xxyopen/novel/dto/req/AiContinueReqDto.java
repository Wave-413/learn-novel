package io.github.xxyopen.novel.dto.req;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.Data;

/**
 * 作家后台 AI 续写请求 DTO
 *
 * @author xiongxiaoyang
 * @date 2026/12/03
 */
@Data
public class AiContinueReqDto {

    @Schema(description = "当前待续写文本", requiredMode = Schema.RequiredMode.REQUIRED)
    @NotBlank(message = "待续写文本不能为空")
    private String text;

    @Schema(description = "续写目标字数（50-2000）", requiredMode = Schema.RequiredMode.REQUIRED)
    @NotNull(message = "续写字数不能为空")
    @Min(value = 50, message = "续写字数不能少于50字")
    @Max(value = 2000, message = "续写字数不能超过2000字")
    private Integer length;

    @Schema(description = "小说ID（可选，用于自动拉取作品背景与前文摘要）")
    private Long bookId;

    @Schema(description = "当前章节ID（可选，用于精确定位该章之前的前文章节）")
    private Long chapterId;

    @Schema(description = "是否自动结合前文上下文，默认 true")
    private Boolean useContext = Boolean.TRUE;

}
