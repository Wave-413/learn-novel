package io.github.xxyopen.novel.core.task;

import com.xxl.job.core.biz.model.ReturnT;
import com.xxl.job.core.handler.annotation.XxlJob;
import io.github.xxyopen.novel.manager.mq.BookEsDlqReplayManager;
import io.github.xxyopen.novel.manager.mq.BookEsDlqReplayManager.DlqReplayResult;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/**
 * ES 更新死信队列（DLQ）XXL-JOB 补偿重放任务
 *
 * @author xiongxiaoyang
 * @date 2026/12/02
 */
@Component
@ConditionalOnProperty(prefix = "spring.amqp", name = "enabled", havingValue = "true")
@RequiredArgsConstructor
@Slf4j
public class BookEsDlqReplayTask {

    private static final int DEFAULT_REPLAY_BATCH_SIZE = 100;

    private final BookEsDlqReplayManager bookEsDlqReplayManager;

    /**
     * XXL-JOB 触发死信队列补偿重放（JobHandler: replayEsBookDlqJobHandler）
     */
    @XxlJob("replayEsBookDlqJobHandler")
    public ReturnT<String> replayEsBookDlq() {
        try {
            DlqReplayResult result = bookEsDlqReplayManager.replayDlqMessages(DEFAULT_REPLAY_BATCH_SIZE);
            log.info("XXL-JOB 执行 ES 死信队列重放完成: {}", result);
            return result.failedCount() == 0 ? ReturnT.SUCCESS : ReturnT.FAIL;
        } catch (Exception ex) {
            log.error("XXL-JOB 执行 ES 死信队列重放异常", ex);
            return ReturnT.FAIL;
        }
    }

}
