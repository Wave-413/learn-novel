package io.github.xxyopen.novel.manager.mq;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.github.xxyopen.novel.core.constant.CacheConsts;
import io.github.xxyopen.novel.dto.mq.BookChangeMsgDto;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;
import org.springframework.util.CollectionUtils;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * MQ 生产者投递失败补偿管理器（Redis Hash 补偿池 + ZSet 指数退避调度 + 超限死信告警池）
 * <p>
 * 仅依赖 {@link StringRedisTemplate} 并内置独立 {@link ObjectMapper}（不启用全局 write-numbers-as-strings），
 * 避免与 {@code RabbitTemplate} 及全局 Jackson 配置产生耦合或循环依赖。
 *
 * @author xiongxiaoyang
 * @date 2026/12/02
 */
@Component
@Slf4j
public class MqReliableCompensateManager {

    private static final long BASE_BACKOFF_MS = 30_000L;
    private static final long MAX_BACKOFF_MS = 480_000L;
    private static final Duration POOL_TTL = Duration.ofDays(7);

    private final StringRedisTemplate stringRedisTemplate;
    private final ObjectMapper objectMapper;

    @Value("${novel.mq.publish-max-retry:5}")
    private int maxRetry = 5;

    public MqReliableCompensateManager(StringRedisTemplate stringRedisTemplate) {
        this.stringRedisTemplate = stringRedisTemplate;
        this.objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    }

    void setMaxRetry(int maxRetry) {
        this.maxRetry = maxRetry;
    }

    /**
     * 记录发送失败的 MQ 消息至 Redis 补偿池（超限转入死信告警池）
     *
     * @param msg    原始消息体
     * @param reason 失败原因
     */
    public void recordFailedPublish(BookChangeMsgDto msg, String reason) {
        if (msg == null || !StringUtils.hasText(msg.getMessageId())) {
            log.error("MQ 投递失败但消息体或 messageId 为空，无法记录补偿池, reason={}, msg={}", reason, msg);
            return;
        }
        String messageId = msg.getMessageId();
        long now = System.currentTimeMillis();
        try {
            Object existingRaw = stringRedisTemplate.opsForHash()
                .get(CacheConsts.MQ_PUBLISH_FAIL_POOL_KEY, messageId);
            int retryCount = 0;
            long firstFailTime = now;
            if (existingRaw != null) {
                FailedPublishRecord existing = deserializeRecord(existingRaw.toString());
                if (existing != null) {
                    retryCount = existing.getRetryCount() + 1;
                    firstFailTime = existing.getFirstFailTime() > 0 ? existing.getFirstFailTime() : now;
                }
            }

            if (retryCount >= maxRetry) {
                FailedPublishRecord deadRecord = FailedPublishRecord.builder()
                    .message(msg)
                    .reason(reason)
                    .retryCount(retryCount)
                    .firstFailTime(firstFailTime)
                    .nextRetryTime(now)
                    .build();
                moveToDeadPool(deadRecord);
                return;
            }

            long nextRetryTime = now + computeBackoffMs(retryCount);
            FailedPublishRecord record = FailedPublishRecord.builder()
                .message(msg)
                .reason(reason)
                .retryCount(retryCount)
                .firstFailTime(firstFailTime)
                .nextRetryTime(nextRetryTime)
                .build();
            String json = objectMapper.writeValueAsString(record);
            stringRedisTemplate.opsForHash().put(CacheConsts.MQ_PUBLISH_FAIL_POOL_KEY, messageId, json);
            stringRedisTemplate.expire(CacheConsts.MQ_PUBLISH_FAIL_POOL_KEY, POOL_TTL);
            stringRedisTemplate.opsForZSet().add(CacheConsts.MQ_PUBLISH_FAIL_RETRY_ZSET_KEY, messageId, nextRetryTime);
            stringRedisTemplate.expire(CacheConsts.MQ_PUBLISH_FAIL_RETRY_ZSET_KEY, POOL_TTL);
            log.warn("MQ 消息已登记至生产者补偿池，等待退避重试: messageId={}, bookId={}, retryCount={}, reason={}",
                messageId, msg.getBookId(), retryCount, reason);
        } catch (DataAccessException | JsonProcessingException ex) {
            log.error("登记 MQ 生产者补偿池失败（已降级为结构化日志兜底）: messageId={}, bookId={}, eventType={}, reason={}",
                messageId, msg.getBookId(), msg.getEventType(), reason, ex);
        }
    }

    /**
     * 拉取已到期的待重发失败消息记录
     *
     * @param batchSize 单次拉取上限
     * @return 待重发记录列表
     */
    public List<FailedPublishRecord> pollDueFailedRecords(int batchSize) {
        int limit = batchSize <= 0 ? 50 : batchSize;
        long now = System.currentTimeMillis();
        try {
            Set<String> dueIds = stringRedisTemplate.opsForZSet()
                .rangeByScore(CacheConsts.MQ_PUBLISH_FAIL_RETRY_ZSET_KEY, 0, now, 0, limit);
            if (CollectionUtils.isEmpty(dueIds)) {
                return Collections.emptyList();
            }
            List<FailedPublishRecord> records = new ArrayList<>(dueIds.size());
            for (String messageId : dueIds) {
                Object raw = stringRedisTemplate.opsForHash()
                    .get(CacheConsts.MQ_PUBLISH_FAIL_POOL_KEY, messageId);
                if (raw == null) {
                    // 清理孤立 ZSet 成员
                    stringRedisTemplate.opsForZSet()
                        .remove(CacheConsts.MQ_PUBLISH_FAIL_RETRY_ZSET_KEY, messageId);
                    continue;
                }
                FailedPublishRecord record = deserializeRecord(raw.toString());
                if (record == null || record.getMessage() == null) {
                    stringRedisTemplate.opsForHash()
                        .delete(CacheConsts.MQ_PUBLISH_FAIL_POOL_KEY, messageId);
                    stringRedisTemplate.opsForZSet()
                        .remove(CacheConsts.MQ_PUBLISH_FAIL_RETRY_ZSET_KEY, messageId);
                    log.error("补偿池记录反序列化失败，已清理损坏条目: messageId={}, raw={}", messageId, raw);
                    continue;
                }
                records.add(record);
            }
            return records;
        } catch (DataAccessException ex) {
            log.warn("拉取 MQ 生产者补偿池待重试记录异常", ex);
            return Collections.emptyList();
        }
    }

    /**
     * 重发前推进重试次数与下次退避时间，防止多节点或并发扫描重复重发；若已达上限则转入死信告警池
     *
     * @param record 待重发记录
     * @return true-允许继续重发；false-已超限转入死信告警池或记录无效
     */
    public boolean prepareForRetry(FailedPublishRecord record) {
        if (record == null || record.getMessage() == null
            || !StringUtils.hasText(record.getMessage().getMessageId())) {
            return false;
        }
        String messageId = record.getMessage().getMessageId();
        try {
            if (record.getRetryCount() >= maxRetry) {
                moveToDeadPool(record);
                return false;
            }
            int nextRetryCount = record.getRetryCount() + 1;
            long now = System.currentTimeMillis();
            long nextRetryTime = now + computeBackoffMs(nextRetryCount);
            record.setRetryCount(nextRetryCount);
            record.setNextRetryTime(nextRetryTime);

            String json = objectMapper.writeValueAsString(record);
            stringRedisTemplate.opsForHash().put(CacheConsts.MQ_PUBLISH_FAIL_POOL_KEY, messageId, json);
            stringRedisTemplate.expire(CacheConsts.MQ_PUBLISH_FAIL_POOL_KEY, POOL_TTL);
            stringRedisTemplate.opsForZSet().add(CacheConsts.MQ_PUBLISH_FAIL_RETRY_ZSET_KEY, messageId, nextRetryTime);
            stringRedisTemplate.expire(CacheConsts.MQ_PUBLISH_FAIL_RETRY_ZSET_KEY, POOL_TTL);
            return true;
        } catch (DataAccessException | JsonProcessingException ex) {
            log.warn("推进 MQ 补偿记录状态异常: messageId={}", messageId, ex);
            return false;
        }
    }

    /**
     * Confirm 回调确认成功后清理补偿池记录
     *
     * @param messageId 消息 ID
     */
    public void markCompensateSuccess(String messageId) {
        if (!StringUtils.hasText(messageId)) {
            return;
        }
        try {
            stringRedisTemplate.opsForHash().delete(CacheConsts.MQ_PUBLISH_FAIL_POOL_KEY, messageId);
            stringRedisTemplate.opsForZSet().remove(CacheConsts.MQ_PUBLISH_FAIL_RETRY_ZSET_KEY, messageId);
            log.info("MQ 补偿重发已获 Broker 确认并清理补偿池: messageId={}", messageId);
        } catch (DataAccessException ex) {
            log.warn("清理 MQ 补偿池成功记录异常: messageId={}", messageId, ex);
        }
    }

    /**
     * 获取补偿池与死信告警池统计指标
     */
    public Map<String, Long> getStats() {
        Map<String, Long> stats = new LinkedHashMap<>();
        try {
            Long pendingCount = stringRedisTemplate.opsForHash().size(CacheConsts.MQ_PUBLISH_FAIL_POOL_KEY);
            Long deadCount = stringRedisTemplate.opsForHash().size(CacheConsts.MQ_PUBLISH_DEAD_POOL_KEY);
            stats.put("pendingPublishRetryCount", pendingCount);
            stats.put("deadPublishCount", deadCount);
        } catch (DataAccessException ex) {
            log.warn("查询 MQ 补偿池统计异常", ex);
            stats.put("pendingPublishRetryCount", -1L);
            stats.put("deadPublishCount", -1L);
        }
        return stats;
    }

    private void moveToDeadPool(FailedPublishRecord record) {
        String messageId = record.getMessage().getMessageId();
        try {
            stringRedisTemplate.opsForHash().delete(CacheConsts.MQ_PUBLISH_FAIL_POOL_KEY, messageId);
            stringRedisTemplate.opsForZSet().remove(CacheConsts.MQ_PUBLISH_FAIL_RETRY_ZSET_KEY, messageId);
            String json = objectMapper.writeValueAsString(record);
            stringRedisTemplate.opsForHash().put(CacheConsts.MQ_PUBLISH_DEAD_POOL_KEY, messageId, json);
            stringRedisTemplate.expire(CacheConsts.MQ_PUBLISH_DEAD_POOL_KEY, POOL_TTL);
        } catch (DataAccessException | JsonProcessingException ex) {
            log.error("写入 MQ 生产者死信告警池失败: messageId={}", messageId, ex);
        }
        log.error("【MQ 告警】消息重发超过最大上限({})，已移入生产者死信告警池需人工介入: messageId={}, bookId={}, reason={}",
            maxRetry, messageId, record.getMessage().getBookId(), record.getReason());
    }

    private long computeBackoffMs(int retryCount) {
        int shift = Math.max(0, Math.min(retryCount, 10));
        return Math.min(BASE_BACKOFF_MS * (1L << shift), MAX_BACKOFF_MS);
    }

    private FailedPublishRecord deserializeRecord(String json) {
        try {
            return objectMapper.readValue(json, FailedPublishRecord.class);
        } catch (JsonProcessingException ex) {
            log.warn("反序列化 FailedPublishRecord 失败: json={}", json, ex);
            return null;
        }
    }

    /**
     * 生产者发送失败补偿记录
     */
    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    @Builder
    public static class FailedPublishRecord {

        private BookChangeMsgDto message;

        private String reason;

        private int retryCount;

        private long firstFailTime;

        private long nextRetryTime;

    }

}
