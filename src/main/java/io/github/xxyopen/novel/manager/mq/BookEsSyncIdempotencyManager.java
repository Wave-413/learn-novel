package io.github.xxyopen.novel.manager.mq;

import io.github.xxyopen.novel.core.constant.CacheConsts;
import io.github.xxyopen.novel.dto.mq.BookChangeMsgDto;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.Collections;

/**
 * ES 同步消费端幂等去重与事件版本号防乱序管理器
 *
 * @author xiongxiaoyang
 * @date 2026/12/02
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class BookEsSyncIdempotencyManager {

    private static final String STATE_PROCESSING = "PROCESSING";
    private static final String STATE_DONE = "DONE";
    private static final Duration PROCESSING_TTL = Duration.ofSeconds(60);
    private static final Duration DONE_TTL = Duration.ofHours(24);
    private static final Duration VERSION_TTL = Duration.ofDays(7);

    /**
     * Lua 脚本：仅当 incomingTimestamp >= currentVersion 时原子推进书籍 ES 同步版本号，防止旧消息覆盖新数据
     */
    private static final DefaultRedisScript<Long> UPDATE_VERSION_SCRIPT = new DefaultRedisScript<>(
        "local cur = redis.call('GET', KEYS[1]) "
            + "if (not cur) or (tonumber(ARGV[1]) >= tonumber(cur)) then "
            + "  redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2]) "
            + "  return 1 "
            + "end "
            + "return 0",
        Long.class);

    /**
     * Lua 脚本：仅当消费标记仍处于 PROCESSING 时释放占位，绝不误删已完成(DONE)记录
     */
    private static final DefaultRedisScript<Long> RELEASE_PROCESSING_SCRIPT = new DefaultRedisScript<>(
        "if redis.call('GET', KEYS[1]) == ARGV[1] then "
            + "  return redis.call('DEL', KEYS[1]) "
            + "end "
            + "return 0",
        Long.class);

    private final StringRedisTemplate stringRedisTemplate;

    /**
     * 尝试抢占消费幂等权并校验事件版本是否乱序
     *
     * @param msg 小说变更消息
     * @return 校验结果
     */
    public ConsumeCheckResult tryAcquire(BookChangeMsgDto msg) {
        if (msg == null || !StringUtils.hasText(msg.getMessageId())) {
            return ConsumeCheckResult.PROCEED;
        }
        String consumedKey = CacheConsts.MQ_BOOK_ES_CONSUMED_KEY_PREFIX + msg.getMessageId();
        try {
            Boolean acquired = stringRedisTemplate.opsForValue()
                .setIfAbsent(consumedKey, STATE_PROCESSING, PROCESSING_TTL);
            if (!Boolean.TRUE.equals(acquired)) {
                String state = stringRedisTemplate.opsForValue().get(consumedKey);
                if (STATE_DONE.equals(state)) {
                    return ConsumeCheckResult.DUPLICATE_DONE;
                }
                return ConsumeCheckResult.DUPLICATE_PROCESSING;
            }

            if (msg.getBookId() != null && msg.getEventTimestamp() != null) {
                String versionKey = CacheConsts.MQ_BOOK_ES_VERSION_KEY_PREFIX + msg.getBookId();
                String versionRaw = stringRedisTemplate.opsForValue().get(versionKey);
                if (StringUtils.hasText(versionRaw)) {
                    try {
                        long latestVersion = Long.parseLong(versionRaw);
                        if (msg.getEventTimestamp() < latestVersion) {
                            releaseProcessing(msg.getMessageId());
                            return ConsumeCheckResult.STALE_VERSION;
                        }
                    } catch (NumberFormatException ex) {
                        log.warn("ES 同步版本号格式非法，忽略本次版本校验: bookId={}, raw={}",
                            msg.getBookId(), versionRaw);
                    }
                }
            }
            return ConsumeCheckResult.PROCEED;
        } catch (DataAccessException ex) {
            // Redis 异常时降级放行，依靠 ES 幂等索引覆盖保证最终一致
            log.warn("检查 ES 消费幂等锁异常，降级放行同步: messageId={}, bookId={}",
                msg.getMessageId(), msg.getBookId(), ex);
            return ConsumeCheckResult.PROCEED;
        }
    }

    /**
     * 标记消息已成功消费并原子推进书籍最新事件版本号
     *
     * @param msg 小说变更消息
     */
    public void markSuccess(BookChangeMsgDto msg) {
        if (msg == null || !StringUtils.hasText(msg.getMessageId())) {
            return;
        }
        try {
            String consumedKey = CacheConsts.MQ_BOOK_ES_CONSUMED_KEY_PREFIX + msg.getMessageId();
            stringRedisTemplate.opsForValue().set(consumedKey, STATE_DONE, DONE_TTL);
            if (msg.getBookId() != null && msg.getEventTimestamp() != null) {
                String versionKey = CacheConsts.MQ_BOOK_ES_VERSION_KEY_PREFIX + msg.getBookId();
                stringRedisTemplate.execute(
                    UPDATE_VERSION_SCRIPT,
                    Collections.singletonList(versionKey),
                    String.valueOf(msg.getEventTimestamp()),
                    String.valueOf(VERSION_TTL.toSeconds()));
            }
        } catch (DataAccessException ex) {
            log.warn("更新 ES 消费完成状态或版本号异常: messageId={}, bookId={}",
                msg.getMessageId(), msg.getBookId(), ex);
        }
    }

    /**
     * 消费失败转入 DLQ 前释放 PROCESSING 占位，确保后续 DLQ 补偿重放可重新消费
     *
     * @param messageId 消息 ID
     */
    public void releaseProcessing(String messageId) {
        if (!StringUtils.hasText(messageId)) {
            return;
        }
        try {
            String consumedKey = CacheConsts.MQ_BOOK_ES_CONSUMED_KEY_PREFIX + messageId;
            stringRedisTemplate.execute(
                RELEASE_PROCESSING_SCRIPT,
                Collections.singletonList(consumedKey),
                STATE_PROCESSING);
        } catch (DataAccessException ex) {
            log.warn("释放 ES 消费 PROCESSING 占位异常: messageId={}", messageId, ex);
        }
    }

    /**
     * 消费前幂等与版本校验结果
     */
    public enum ConsumeCheckResult {
        /**
         * 校验通过，允许同步 ES
         */
        PROCEED,
        /**
         * 消息已消费完成（重复投递），直接 ACK 跳过
         */
        DUPLICATE_DONE,
        /**
         * 相同 messageId 正在被其他消费者处理中
         */
        DUPLICATE_PROCESSING,
        /**
         * 乱序旧事件（时间戳早于 ES 已同步的最新版本），直接 ACK 丢弃防止覆盖最新数据
         */
        STALE_VERSION
    }

}
