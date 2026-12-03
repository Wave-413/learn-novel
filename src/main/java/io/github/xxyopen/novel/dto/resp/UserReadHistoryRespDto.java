package io.github.xxyopen.novel.dto.resp;

import com.fasterxml.jackson.annotation.JsonFormat;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

/**
 * 用户阅读历史 响应DTO
 *
 * @author xiongxiaoyang
 * @date 2026/12/03
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class UserReadHistoryRespDto {

    @Schema(description = "小说ID")
    private Long bookId;

    @Schema(description = "小说名")
    private String bookName;

    @Schema(description = "小说封面地址")
    private String picUrl;

    @Schema(description = "作家名")
    private String authorName;

    @Schema(description = "类别名")
    private String categoryName;

    @Schema(description = "最新章节ID")
    private Long lastChapterId;

    @Schema(description = "最新章节名")
    private String lastChapterName;

    @Schema(description = "上一次阅读的章节ID")
    private Long preContentId;

    @Schema(description = "上一次阅读的章节名")
    private String preChapterName;

    @Schema(description = "最近阅读时间")
    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    private LocalDateTime readTime;

}
