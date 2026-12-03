package io.github.xxyopen.novel.manager.redis;

import io.github.xxyopen.novel.core.common.constant.ErrorCodeEnum;
import io.github.xxyopen.novel.core.common.exception.BusinessException;
import io.github.xxyopen.novel.core.config.AiProperties;
import io.github.xxyopen.novel.core.constant.CacheConsts;
import io.github.xxyopen.novel.dto.resp.AiQuotaRespDto;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.data.redis.core.script.RedisScript;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@link AiQuotaManager} 单元测试
 *
 * @author xiongxiaoyang
 * @date 2026/12/03
 */
@ExtendWith(MockitoExtension.class)
class AiQuotaManagerTest {

    @Mock
    private StringRedisTemplate stringRedisTemplate;

    @Mock
    private ValueOperations<String, String> valueOperations;

    private AiProperties aiProperties;

    private AiQuotaManager aiQuotaManager;

    @BeforeEach
    void setUp() {
        aiProperties = new AiProperties();
        aiProperties.setRateLimitPerMinute(10);
        aiProperties.setRateLimitWindowSeconds(60);
        aiProperties.setDailyQuotaLimit(50);
        aiQuotaManager = new AiQuotaManager(stringRedisTemplate, aiProperties);
    }

    @Test
    @SuppressWarnings("unchecked")
    void acquireShouldSucceedAndReturnRemainingQuota() {
        when(stringRedisTemplate.execute(any(RedisScript.class), anyList(),
            anyString(), anyString(), anyString(), anyString(), anyString(), anyString()))
            .thenReturn(List.of(1L, 2L, 3L));

        AiQuotaManager.AcquireResult result = aiQuotaManager.acquire(1001L);

        assertThat(result.dailyLimit()).isEqualTo(50);
        assertThat(result.dailyUsed()).isEqualTo(3);
        assertThat(result.dailyRemaining()).isEqualTo(47);
        assertThat(result.dateKey()).hasSize(8);

        ArgumentCaptor<List<String>> keysCaptor = ArgumentCaptor.forClass(List.class);
        verify(stringRedisTemplate).execute(any(RedisScript.class), keysCaptor.capture(),
            anyString(), anyString(), anyString(), anyString(), anyString(), anyString());
        assertThat(keysCaptor.getValue().get(0))
            .isEqualTo(CacheConsts.AI_RATE_LIMIT_KEY_PREFIX + "1001");
        assertThat(keysCaptor.getValue().get(1))
            .isEqualTo(CacheConsts.AI_DAILY_QUOTA_KEY_PREFIX + result.dateKey() + ":1001");
    }

    @Test
    @SuppressWarnings("unchecked")
    void acquireShouldThrowRateLimitExceptionWhenWindowExceeded() {
        when(stringRedisTemplate.execute(any(RedisScript.class), anyList(),
            anyString(), anyString(), anyString(), anyString(), anyString(), anyString()))
            .thenReturn(List.of(-1L, 10L, 5L));

        assertThatThrownBy(() -> aiQuotaManager.acquire(1001L))
            .isInstanceOf(BusinessException.class)
            .extracting("errorCodeEnum")
            .isEqualTo(ErrorCodeEnum.AI_RATE_LIMIT_EXCEEDED);
    }

    @Test
    @SuppressWarnings("unchecked")
    void acquireShouldThrowDailyQuotaExceptionWhenDailyLimitReached() {
        when(stringRedisTemplate.execute(any(RedisScript.class), anyList(),
            anyString(), anyString(), anyString(), anyString(), anyString(), anyString()))
            .thenReturn(List.of(-2L, 1L, 50L));

        assertThatThrownBy(() -> aiQuotaManager.acquire(1001L))
            .isInstanceOf(BusinessException.class)
            .extracting("errorCodeEnum")
            .isEqualTo(ErrorCodeEnum.AI_DAILY_QUOTA_EXCEEDED);
    }

    @Test
    @SuppressWarnings("unchecked")
    void acquireShouldFailClosedWhenRedisThrowsException() {
        when(stringRedisTemplate.execute(any(RedisScript.class), anyList(),
            anyString(), anyString(), anyString(), anyString(), anyString(), anyString()))
            .thenThrow(new QueryTimeoutException("Redis down"));

        assertThatThrownBy(() -> aiQuotaManager.acquire(1001L))
            .isInstanceOf(BusinessException.class)
            .extracting("errorCodeEnum")
            .isEqualTo(ErrorCodeEnum.MIDDLEWARE_SERVICE_ERROR);
    }

    @Test
    @SuppressWarnings("unchecked")
    void refundDailyQuotaShouldExecuteAndSwallowRedisErrors() {
        when(stringRedisTemplate.execute(any(RedisScript.class), anyList()))
            .thenReturn(2L)
            .thenThrow(new QueryTimeoutException("Redis timeout"));

        aiQuotaManager.refundDailyQuota(1001L, "20261203");
        aiQuotaManager.refundDailyQuota(1001L, "20261203");

        verify(stringRedisTemplate, org.mockito.Mockito.times(2))
            .execute(any(RedisScript.class),
                org.mockito.ArgumentMatchers.eq(
                    List.of(CacheConsts.AI_DAILY_QUOTA_KEY_PREFIX + "20261203:1001")));
    }

    @Test
    void getQuotaStatusShouldReturnUsedAndRemaining() {
        when(stringRedisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(anyString())).thenReturn("12").thenReturn(null);

        AiQuotaRespDto first = aiQuotaManager.getQuotaStatus(1001L);
        assertThat(first.getDailyLimit()).isEqualTo(50);
        assertThat(first.getDailyUsed()).isEqualTo(12);
        assertThat(first.getDailyRemaining()).isEqualTo(38);
        assertThat(first.getRateLimitPerMinute()).isEqualTo(10);

        AiQuotaRespDto second = aiQuotaManager.getQuotaStatus(1001L);
        assertThat(second.getDailyUsed()).isZero();
        assertThat(second.getDailyRemaining()).isEqualTo(50);
    }

}
