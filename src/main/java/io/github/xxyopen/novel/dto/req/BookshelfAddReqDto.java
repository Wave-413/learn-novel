package io.github.xxyopen.novel.dto.req;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.Data;

/**
 * 加入书架 请求DTO
 *
 * @author xiongxiaoyang
 * @date 2026/12/03
 */
@Data
public class BookshelfAddReqDto {

    /**
     * 小说ID
     */
    @Schema(description = "小说ID", requiredMode = Schema.RequiredMode.REQUIRED)
    @NotNull(message = "小说ID不能为空")
    private Long bookId;

    /**
     * 上一次阅读的章节ID（可选，未传时自动关联阅读进度或首章）
     */
    @Schema(description = "上一次阅读的章节ID")
    private Long preContentId;

}
