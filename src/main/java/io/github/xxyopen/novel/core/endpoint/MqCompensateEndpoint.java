package io.github.xxyopen.novel.core.endpoint;

import io.github.xxyopen.novel.core.task.MqPublishCompensateTask;
import io.github.xxyopen.novel.manager.mq.BookEsDlqReplayManager;
import io.github.xxyopen.novel.manager.mq.BookEsDlqReplayManager.DlqReplayResult;
import io.github.xxyopen.novel.manager.mq.MqReliableCompensateManager;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.boot.actuate.endpoint.annotation.WriteOperation;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.lang.Nullable;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * MQ 可靠性监控与手动补偿运维端点（路径：/actuator/mq-compensate，受 ENDPOINT_ADMIN 认证保护）
 *
 * @author xiongxiaoyang
 * @date 2026/12/02
 */
@Component
@Endpoint(id = "mq-compensate")
@ConditionalOnProperty(prefix = "spring.amqp", name = "enabled", havingValue = "true")
@RequiredArgsConstructor
public class MqCompensateEndpoint {

    private final MqReliableCompensateManager compensateManager;

    private final BookEsDlqReplayManager bookEsDlqReplayManager;

    private final MqPublishCompensateTask mqPublishCompensateTask;

    /**
     * GET /actuator/mq-compensate：查看生产者补偿池、死信告警池与消费端 DLQ 积压数量
     */
    @ReadOperation
    public Map<String, Object> status() {
        Map<String, Object> result = new LinkedHashMap<>(compensateManager.getStats());
        result.put("esDlqMessageCount", bookEsDlqReplayManager.getDlqMessageCount());
        return result;
    }

    /**
     * POST /actuator/mq-compensate：手动触发 DLQ 重放或生产者失败消息立即补偿
     *
     * @param action       dlq / publish / all（默认 all）
     * @param maxBatchSize 单次处理上限（默认 100）
     * @return 执行摘要
     */
    @WriteOperation
    public Map<String, Object> replay(@Nullable String action, @Nullable Integer maxBatchSize) {
        String resolvedAction = StringUtils.hasText(action) ? action.trim() : "all";
        int batchSize = (maxBatchSize == null || maxBatchSize <= 0) ? 100 : maxBatchSize;
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("action", resolvedAction);

        if ("dlq".equalsIgnoreCase(resolvedAction) || "all".equalsIgnoreCase(resolvedAction)) {
            DlqReplayResult dlqResult = bookEsDlqReplayManager.replayDlqMessages(batchSize);
            result.put("dlqReplay", dlqResult);
        }
        if ("publish".equalsIgnoreCase(resolvedAction) || "all".equalsIgnoreCase(resolvedAction)) {
            int publishRetried = mqPublishCompensateTask.retryDueMessages(batchSize);
            result.put("publishRetriedCount", publishRetried);
        }
        result.put("currentStats", status());
        return result;
    }

}
