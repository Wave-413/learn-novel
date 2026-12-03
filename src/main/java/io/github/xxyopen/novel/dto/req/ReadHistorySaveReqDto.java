package io.github.xxyopen.novel.dto.req;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.Data;

/**
 * 保存阅读进度 请求DTO
 *
 * @author xiongxiaoyang
 * @date 2026/12/03
 */
@Data
public class ReadHistorySaveReqDto {

    /**
     * 小说ID
     */
    @Schema(description = "小说ID", requiredMode = Schema.RequiredMode.REQUIRED)
    @NotNull(message = "小说ID不能为空")
    private Long bookId;

    /**
     * 上一次阅读的章节ID
     */
    @Schema(description = "上一次阅读的章节ID", requiredMode = Schema.RequiredMode.REQUIRED)
    @NotNull(message = "章节ID不能为空")
    private Long preContentId;

}
