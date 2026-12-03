package io.github.xxyopen.novel.dto.mq;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serial;
import java.io.Serializable;

/**
 * 小说信息变更 MQ 消息体
 *
 * @author xiongxiaoyang
 * @date 2026/12/02
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class BookChangeMsgDto implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    /**
     * 消息全局唯一 ID（用于生产者补偿池去重与消费端幂等校验）
     */
    private String messageId;

    /**
     * 变更的小说 ID
     */
    private Long bookId;

    /**
     * 单调递增事件版本号（毫秒级时间戳，防止并发乱序覆盖 ES 最新数据）
     */
    private Long eventTimestamp;

    /**
     * 变更事件类型（CHAPTER_SAVE / CHAPTER_UPDATE / CHAPTER_DELETE / BOOK_CHANGE / DLQ_REPLAY）
     */
    private String eventType;

}
