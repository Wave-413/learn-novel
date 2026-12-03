package io.github.xxyopen.novel.core.task;

import com.xxl.job.core.biz.model.ReturnT;
import com.xxl.job.core.handler.annotation.XxlJob;
import io.github.xxyopen.novel.manager.mq.AmqpMsgManager;
import io.github.xxyopen.novel.manager.mq.MqReliableCompensateManager;
import io.github.xxyopen.novel.manager.mq.MqReliableCompensateManager.FailedPublishRecord;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * MQ 生产者投递失败补偿扫描任务（支持 @Scheduled 自动扫描与 XXL-JOB 触发）
 *
 * @author xiongxiaoyang
 * @date 2026/12/02
 */
@Component
@ConditionalOnProperty(prefix = "spring.amqp", name = "enabled", havingValue = "true")
@RequiredArgsConstructor
@Slf4j
public class MqPublishCompensateTask {

    private static final int DEFAULT_BATCH_SIZE = 50;

    private final MqReliableCompensateManager compensateManager;

    private final AmqpMsgManager amqpMsgManager;

    /**
     * 定时扫描到期未确认消息并重发
     */
    @Scheduled(
        fixedDelayString = "${novel.mq.publish-compensate-interval-ms:30000}",
        initialDelay = 30000
    )
    public void scheduledCompensate() {
        try {
            int retried = retryDueMessages(DEFAULT_BATCH_SIZE);
            if (retried > 0) {
                log.info("MQ 生产者失败补偿任务完成，本轮触发重发数={}", retried);
            }
        } catch (Exception ex) {
            log.error("MQ 生产者失败补偿任务执行异常", ex);
        }
    }

    /**
     * 兼容 XXL-JOB 触发 MQ 生产者失败补偿扫描
     */
    @XxlJob("mqPublishCompensateJobHandler")
    public ReturnT<String> xxlJobCompensate() {
        try {
            int retried = retryDueMessages(DEFAULT_BATCH_SIZE);
            log.info("XXL-JOB MQ 生产者失败补偿完成，本轮触发重发数={}", retried);
            return ReturnT.SUCCESS;
        } catch (Exception ex) {
            log.error("XXL-JOB MQ 生产者失败补偿执行失败", ex);
            return ReturnT.FAIL;
        }
    }

    public int retryDueMessages(int batchSize) {
        List<FailedPublishRecord> dueRecords = compensateManager.pollDueFailedRecords(batchSize);
        int retried = 0;
        for (FailedPublishRecord record : dueRecords) {
            if (!compensateManager.prepareForRetry(record)) {
                continue;
            }
            amqpMsgManager.resendBookChangeMsg(record.getMessage());
            retried++;
        }
        return retried;
    }

}
