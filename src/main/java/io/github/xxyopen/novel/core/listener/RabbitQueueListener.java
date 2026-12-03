package io.github.xxyopen.novel.core.listener;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch.core.DeleteResponse;
import co.elastic.clients.elasticsearch.core.IndexResponse;
import com.rabbitmq.client.Channel;
import io.github.xxyopen.novel.core.constant.AmqpConsts;
import io.github.xxyopen.novel.core.constant.EsConsts;
import io.github.xxyopen.novel.dao.entity.BookInfo;
import io.github.xxyopen.novel.dao.mapper.BookInfoMapper;
import io.github.xxyopen.novel.dto.es.EsBookDto;
import io.github.xxyopen.novel.dto.mq.BookChangeMsgDto;
import io.github.xxyopen.novel.manager.mq.BookEsSyncIdempotencyManager;
import io.github.xxyopen.novel.manager.mq.BookEsSyncIdempotencyManager.ConsumeCheckResult;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import java.io.IOException;

/**
 * Rabbit 队列监听器（手动 ACK + 消费幂等 + 版本防乱序 + 有限重试 + 死信兜底）
 *
 * @author xiongxiaoyang
 * @date 2022/5/25
 */
@Component
@ConditionalOnProperty(prefix = "spring", name = {"elasticsearch.enabled",
    "amqp.enabled"}, havingValue = "true")
@RequiredArgsConstructor
@Slf4j
public class RabbitQueueListener {

    private final BookInfoMapper bookInfoMapper;

    private final ElasticsearchClient esClient;

    private final BookEsSyncIdempotencyManager idempotencyManager;

    @Value("${novel.mq.consumer-max-retry-attempts:3}")
    private int maxRetryAttempts = 3;

    @Value("${novel.mq.consumer-retry-backoff-ms:1000}")
    private long retryBackoffMs = 1000L;

    void setMaxRetryAttempts(int maxRetryAttempts) {
        this.maxRetryAttempts = maxRetryAttempts;
    }

    void setRetryBackoffMs(long retryBackoffMs) {
        this.retryBackoffMs = retryBackoffMs;
    }

    /**
     * 监听小说信息改变的 ES 更新队列，更新最新小说信息到 ES
     */
    @RabbitListener(queues = AmqpConsts.BookChangeMq.QUEUE_ES_UPDATE)
    public void updateEsBook(BookChangeMsgDto msg, Message rawMessage, Channel channel)
        throws IOException {
        long deliveryTag = rawMessage.getMessageProperties().getDeliveryTag();
        if (msg == null || msg.getBookId() == null || !StringUtils.hasText(msg.getMessageId())) {
            log.error("收到非法小说变更 MQ 消息，拒绝并直接转入死信队列: deliveryTag={}, msg={}",
                deliveryTag, msg);
            channel.basicNack(deliveryTag, false, false);
            return;
        }

        int attempts = Math.max(1, maxRetryAttempts);
        boolean acquiredProceed = false;

        for (int attempt = 1; attempt <= attempts; attempt++) {
            try {
                if (!acquiredProceed) {
                    ConsumeCheckResult checkResult = idempotencyManager.tryAcquire(msg);
                    if (checkResult == ConsumeCheckResult.DUPLICATE_DONE) {
                        log.info("检测到重复消息(已消费)，幂等跳过并 ACK: messageId={}, bookId={}",
                            msg.getMessageId(), msg.getBookId());
                        channel.basicAck(deliveryTag, false);
                        return;
                    }
                    if (checkResult == ConsumeCheckResult.STALE_VERSION) {
                        log.info("检测到乱序旧版本消息，直接丢弃并 ACK 防止覆盖最新 ES 数据: messageId={}, bookId={}, eventTimestamp={}",
                            msg.getMessageId(), msg.getBookId(), msg.getEventTimestamp());
                        channel.basicAck(deliveryTag, false);
                        return;
                    }
                    if (checkResult == ConsumeCheckResult.DUPLICATE_PROCESSING) {
                        log.warn("相同消息正在处理中 (attempt={}/{}): messageId={}, bookId={}",
                            attempt, attempts, msg.getMessageId(), msg.getBookId());
                        if (attempt < attempts) {
                            sleepBeforeRetry(attempt);
                            continue;
                        }
                        break;
                    }
                    acquiredProceed = true;
                }

                syncBookToEs(msg, attempt);
                idempotencyManager.markSuccess(msg);
                channel.basicAck(deliveryTag, false);
                return;
            } catch (Exception ex) {
                log.warn("ES 小说索引同步失败 (attempt={}/{}): messageId={}, bookId={}, error={}",
                    attempt, attempts, msg.getMessageId(), msg.getBookId(), ex.getMessage(), ex);
                if (attempt < attempts && !sleepBeforeRetry(attempt)) {
                    break;
                }
            }
        }

        if (acquiredProceed) {
            idempotencyManager.releaseProcessing(msg.getMessageId());
        }
        log.error("ES 小说索引同步重试耗尽，Nack 拒绝消息并路由至死信队列(DLQ): messageId={}, bookId={}, maxAttempts={}",
            msg.getMessageId(), msg.getBookId(), attempts);
        channel.basicNack(deliveryTag, false, false);
    }

    private void syncBookToEs(BookChangeMsgDto msg, int attempt) throws IOException {
        BookInfo bookInfo = bookInfoMapper.selectById(msg.getBookId());
        if (bookInfo == null) {
            DeleteResponse deleteResponse = esClient.delete(d -> d
                .index(EsConsts.BookIndex.INDEX_NAME)
                .id(msg.getBookId().toString())
            );
            log.warn("MySQL 中小说记录已不存在，已清理 ES 文档防止脏数据: messageId={}, bookId={}, result={}",
                msg.getMessageId(), msg.getBookId(), deleteResponse.result());
            return;
        }
        IndexResponse response = esClient.index(i -> i
            .index(EsConsts.BookIndex.INDEX_NAME)
            .id(bookInfo.getId().toString())
            .document(EsBookDto.build(bookInfo))
        );
        log.info("ES 小说索引同步成功: messageId={}, bookId={}, eventType={}, version={}, attempt={}",
            msg.getMessageId(), bookInfo.getId(), msg.getEventType(), response.version(), attempt);
    }

    private boolean sleepBeforeRetry(int attempt) {
        if (retryBackoffMs <= 0) {
            return true;
        }
        try {
            Thread.sleep(retryBackoffMs * attempt);
            return true;
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

}
