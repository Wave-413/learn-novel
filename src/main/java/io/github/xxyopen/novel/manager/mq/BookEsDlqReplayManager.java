package io.github.xxyopen.novel.manager.mq;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.GetResponse;
import io.github.xxyopen.novel.core.constant.AmqpConsts;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.io.IOException;

/**
 * ES 同步死信队列（DLQ）补偿重放管理器
 *
 * @author xiongxiaoyang
 * @date 2026/12/02
 */
@Component
@ConditionalOnProperty(prefix = "spring.amqp", name = "enabled", havingValue = "true")
@RequiredArgsConstructor
@Slf4j
public class BookEsDlqReplayManager {

    private static final int DEFAULT_BATCH_SIZE = 100;
    private static final int MAX_BATCH_SIZE = 500;

    private final RabbitTemplate rabbitTemplate;

    /**
     * 从死信队列拉取积压消息，按点对点方式精确重投回 {@code QUEUE-ES-BOOK-UPDATE}
     *
     * @param maxBatchSize 单轮最大重放条数（1~500，<=0 默认 100）
     * @return 重放统计结果
     */
    public DlqReplayResult replayDlqMessages(int maxBatchSize) {
        int limit = maxBatchSize <= 0 ? DEFAULT_BATCH_SIZE : Math.min(maxBatchSize, MAX_BATCH_SIZE);
        DlqReplayResult result = rabbitTemplate.execute(channel -> {
            int replayed = 0;
            int failed = 0;
            for (int i = 0; i < limit; i++) {
                GetResponse response = channel.basicGet(AmqpConsts.BookChangeMq.DLQ_ES_UPDATE, false);
                if (response == null) {
                    break;
                }
                long deliveryTag = response.getEnvelope().getDeliveryTag();
                try {
                    AMQP.BasicProperties props = buildReplayProperties(response.getProps());
                    channel.basicPublish("", AmqpConsts.BookChangeMq.QUEUE_ES_UPDATE, props,
                        response.getBody());
                    channel.basicAck(deliveryTag, false);
                    replayed++;
                } catch (Exception ex) {
                    failed++;
                    log.error("重放 DLQ 消息失败，已放回 DLQ 并中止本轮: deliveryTag={}", deliveryTag, ex);
                    channel.basicNack(deliveryTag, false, true);
                    break;
                }
            }
            long remaining = safeGetQueueCount(channel, AmqpConsts.BookChangeMq.DLQ_ES_UPDATE);
            return new DlqReplayResult(replayed, failed, remaining);
        });
        DlqReplayResult safeResult = result != null ? result : new DlqReplayResult(0, 0, -1L);
        log.info("DLQ 补偿重放执行完成: replayed={}, failed={}, remaining={}",
            safeResult.replayedCount(), safeResult.failedCount(), safeResult.remainingDlqCount());
        return safeResult;
    }

    /**
     * 查询当前 DLQ 队列积压消息数
     *
     * @return 队列深度，查询异常时返回 -1
     */
    public long getDlqMessageCount() {
        try {
            Long count = rabbitTemplate.execute(
                channel -> safeGetQueueCount(channel, AmqpConsts.BookChangeMq.DLQ_ES_UPDATE));
            return count != null ? count : -1L;
        } catch (Exception ex) {
            log.warn("查询 ES 更新死信队列深度失败", ex);
            return -1L;
        }
    }

    private AMQP.BasicProperties buildReplayProperties(AMQP.BasicProperties sourceProps) {
        if (sourceProps == null) {
            return new AMQP.BasicProperties.Builder()
                .deliveryMode(2)
                .contentType("application/json")
                .build();
        }
        return sourceProps.builder()
            .deliveryMode(2)
            .build();
    }

    private long safeGetQueueCount(Channel channel, String queueName) {
        try {
            AMQP.Queue.DeclareOk ok = channel.queueDeclarePassive(queueName);
            return ok != null ? ok.getMessageCount() : -1L;
        } catch (IOException ex) {
            log.warn("被动声明查询队列深度失败: queue={}", queueName, ex);
            return -1L;
        }
    }

    /**
     * DLQ 补偿重放结果
     */
    public record DlqReplayResult(int replayedCount, int failedCount, long remainingDlqCount) {
    }

}
