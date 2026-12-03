package io.github.xxyopen.novel.manager.redis;

import io.github.xxyopen.novel.core.common.constant.ErrorCodeEnum;
import io.github.xxyopen.novel.core.common.exception.BusinessException;
import io.github.xxyopen.novel.core.config.AiProperties;
import io.github.xxyopen.novel.core.constant.CacheConsts;
import io.github.xxyopen.novel.dto.resp.AiQuotaRespDto;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;

/**
 * 作家 AI 助手 Redis 原子限流（ZSet 滑动窗口）与每日调用额度管理器
 *
 * @author xiongxiaoyang
 * @date 2026/12/03
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class AiQuotaManager {

    private static final ZoneId SHANGHAI_ZONE = ZoneId.of("Asia/Shanghai");
    private static final DateTimeFormatter DATE_FORMATTER = DateTimeFormatter.ofPattern("yyyyMMdd");

    /**
     * 原子检查并扣减（滑动窗口限流 + 每日额度）：
     * 返回 {status, windowCount, dailyUsed}：
     * - status = 1: 放行成功
     * - status = -1: 触发窗口频率限制
     * - status = -2: 触发当日调用额度上限
     */
    @SuppressWarnings("rawtypes")
    private static final DefaultRedisScript<List> ACQUIRE_QUOTA_SCRIPT = new DefaultRedisScript<>(
        """
            local rateKey = KEYS[1]
            local quotaKey = KEYS[2]
            local nowMs = tonumber(ARGV[1])
            local windowMs = tonumber(ARGV[2])
            local rateLimit = tonumber(ARGV[3])
            local dailyLimit = tonumber(ARGV[4])
            local member = ARGV[5]
            local dailyTtlSec = tonumber(ARGV[6])

            redis.call('ZREMRANGEBYSCORE', rateKey, '-inf', nowMs - windowMs)
            local currentWindowCount = redis.call('ZCARD', rateKey)
            if currentWindowCount >= rateLimit then
                return {-1, currentWindowCount, tonumber(redis.call('GET', quotaKey) or '0')}
            end

            local currentDailyUsed = tonumber(redis.call('GET', quotaKey) or '0')
            if currentDailyUsed >= dailyLimit then
                return {-2, currentWindowCount, currentDailyUsed}
            end

            redis.call('ZADD', rateKey, nowMs, member)
            redis.call('PEXPIRE', rateKey, windowMs)
            local newDailyUsed = redis.call('INCR', quotaKey)
            if newDailyUsed == 1 then
                redis.call('EXPIRE', quotaKey, dailyTtlSec)
            end
            return {1, currentWindowCount + 1, newDailyUsed}
            """,
        List.class
    );

    /**
     * 安全退还 1 次日额度（仅在大于 0 时 DECR，避免退成负数）
     */
    private static final DefaultRedisScript<Long> REFUND_DAILY_QUOTA_SCRIPT = new DefaultRedisScript<>(
        """
            local current = tonumber(redis.call('GET', KEYS[1]) or '0')
            if current > 0 then
                return redis.call('DECR', KEYS[1])
            end
            return 0
            """,
        Long.class
    );

    private final StringRedisTemplate stringRedisTemplate;

    private final AiProperties aiProperties;

    /**
     * 扣减一次 AI 调用配额与滑动窗口名额（Fail-Closed：Redis 异常时拒绝调用以保护外部付费 API Key）
     *
     * @param userId 当前登录用户ID
     * @return 扣减后的配额快照
     */
    public AcquireResult acquire(Long userId) {
        if (userId == null) {
            throw new BusinessException(ErrorCodeEnum.USER_UN_AUTH);
        }
        ZonedDateTime now = ZonedDateTime.now(SHANGHAI_ZONE);
        String dateKey = DATE_FORMATTER.format(now);
        long nowMs = now.toInstant().toEpochMilli();
        long windowMs = Math.max(1L, aiProperties.getRateLimitWindowSeconds()) * 1000L;
        int rateLimit = Math.max(1, aiProperties.getRateLimitPerMinute());
        int dailyLimit = Math.max(1, aiProperties.getDailyQuotaLimit());
        long dailyTtlSec = secondsUntilNextMidnight(now) + 60L;

        String rateKey = CacheConsts.AI_RATE_LIMIT_KEY_PREFIX + userId;
        String quotaKey = CacheConsts.AI_DAILY_QUOTA_KEY_PREFIX + dateKey + ":" + userId;
        String member = nowMs + ":" + UUID.randomUUID();

        List<?> result;
        try {
            result = stringRedisTemplate.execute(
                ACQUIRE_QUOTA_SCRIPT,
                List.of(rateKey, quotaKey),
                String.valueOf(nowMs),
                String.valueOf(windowMs),
                String.valueOf(rateLimit),
                String.valueOf(dailyLimit),
                member,
                String.valueOf(dailyTtlSec)
            );
        } catch (DataAccessException ex) {
            log.error("Redis 执行 AI 限流与日额度扣减失败，采取 Fail-Closed 策略拒绝本次调用，userId={}",
                userId, ex);
            throw new BusinessException(ErrorCodeEnum.MIDDLEWARE_SERVICE_ERROR);
        }

        if (result == null || result.size() < 3) {
            log.error("AI 限流 Lua 脚本返回结果异常: {}, userId={}", result, userId);
            throw new BusinessException(ErrorCodeEnum.MIDDLEWARE_SERVICE_ERROR);
        }

        long status = toLong(result.get(0));
        int dailyUsed = (int) toLong(result.get(2));
        if (status == -1L) {
            throw new BusinessException(ErrorCodeEnum.AI_RATE_LIMIT_EXCEEDED);
        }
        if (status == -2L) {
            throw new BusinessException(ErrorCodeEnum.AI_DAILY_QUOTA_EXCEEDED);
        }
        if (status != 1L) {
            log.error("AI 限流 Lua 脚本返回未知状态码: {}, userId={}", status, userId);
            throw new BusinessException(ErrorCodeEnum.MIDDLEWARE_SERVICE_ERROR);
        }

        int dailyRemaining = Math.max(0, dailyLimit - dailyUsed);
        return new AcquireResult(dateKey, dailyLimit, dailyUsed, dailyRemaining);
    }

    /**
     * 首字未生成前若上游 AI 服务异常，安全退还 1 次当日额度（吞掉 Redis 异常避免掩盖原始错误）
     *
     * @param userId  用户ID
     * @param dateKey 扣减时对应的自然日 yyyyMMdd
     */
    public void refundDailyQuota(Long userId, String dateKey) {
        if (userId == null || dateKey == null || dateKey.isBlank()) {
            return;
        }
        String quotaKey = CacheConsts.AI_DAILY_QUOTA_KEY_PREFIX + dateKey + ":" + userId;
        try {
            stringRedisTemplate.execute(REFUND_DAILY_QUOTA_SCRIPT, List.of(quotaKey));
        } catch (DataAccessException ex) {
            log.warn("退还 AI 每日额度失败，userId={}, dateKey={}", userId, dateKey, ex);
        }
    }

    /**
     * 查询当前用户今日 AI 配额与限流配置快照
     *
     * @param userId 用户ID
     * @return 配额信息
     */
    public AiQuotaRespDto getQuotaStatus(Long userId) {
        if (userId == null) {
            throw new BusinessException(ErrorCodeEnum.USER_UN_AUTH);
        }
        String dateKey = DATE_FORMATTER.format(ZonedDateTime.now(SHANGHAI_ZONE));
        String quotaKey = CacheConsts.AI_DAILY_QUOTA_KEY_PREFIX + dateKey + ":" + userId;
        int dailyLimit = Math.max(1, aiProperties.getDailyQuotaLimit());
        int dailyUsed = 0;
        try {
            String raw = stringRedisTemplate.opsForValue().get(quotaKey);
            if (raw != null && !raw.isBlank()) {
                dailyUsed = Math.max(0, Integer.parseInt(raw.trim()));
            }
        } catch (NumberFormatException ex) {
            log.warn("解析 AI 日额度缓存失败，quotaKey={}", quotaKey, ex);
        } catch (DataAccessException ex) {
            log.error("查询 Redis AI 日额度失败，userId={}", userId, ex);
            throw new BusinessException(ErrorCodeEnum.MIDDLEWARE_SERVICE_ERROR);
        }
        return AiQuotaRespDto.builder()
            .dailyLimit(dailyLimit)
            .dailyUsed(dailyUsed)
            .dailyRemaining(Math.max(0, dailyLimit - dailyUsed))
            .rateLimitPerMinute(Math.max(1, aiProperties.getRateLimitPerMinute()))
            .rateLimitWindowSeconds(Math.max(1, aiProperties.getRateLimitWindowSeconds()))
            .build();
    }

    private long secondsUntilNextMidnight(ZonedDateTime now) {
        ZonedDateTime nextMidnight = now.toLocalDate().plusDays(1).atStartOfDay(SHANGHAI_ZONE);
        return Math.max(60L, ChronoUnit.SECONDS.between(now, nextMidnight));
    }

    private long toLong(Object value) {
        if (value instanceof Number number) {
            return number.longValue();
        }
        return Long.parseLong(String.valueOf(value));
    }

    /**
     * 额度扣减结果快照
     */
    public record AcquireResult(String dateKey, int dailyLimit, int dailyUsed, int dailyRemaining) {
    }

}
