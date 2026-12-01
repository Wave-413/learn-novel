package io.github.xxyopen.novel.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 小说点击量增量 DTO（用于 Redis 缓冲聚合后批量回写 MySQL）
 *
 * @author xiongxiaoyang
 * @date 2026/12/01
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class BookVisitCountDeltaDto {

    /**
     * 小说 ID
     */
    private Long bookId;

    /**
     * 累计新增点击量
     */
    private Long delta;

}
