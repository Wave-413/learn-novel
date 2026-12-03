package io.github.xxyopen.novel.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 用户实时阅读进度内部传输对象
 *
 * @author xiongxiaoyang
 * @date 2026/12/03
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class UserReadProgressDto {

    /**
     * 用户ID
     */
    private Long userId;

    /**
     * 小说ID
     */
    private Long bookId;

    /**
     * 上一次阅读的章节ID
     */
    private Long preContentId;

    /**
     * 更新时间毫秒时间戳
     */
    private Long updateTimeMillis;

}
