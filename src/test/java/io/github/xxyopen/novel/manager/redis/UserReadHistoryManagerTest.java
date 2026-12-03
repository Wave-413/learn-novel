package io.github.xxyopen.novel.manager.redis;

import io.github.xxyopen.novel.core.constant.CacheConsts;
import io.github.xxyopen.novel.dao.entity.UserReadHistory;
import io.github.xxyopen.novel.dao.mapper.UserBookshelfMapper;
import io.github.xxyopen.novel.dao.mapper.UserReadHistoryMapper;
import io.github.xxyopen.novel.dto.UserReadProgressDto;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * {@link UserReadHistoryManager} 单元测试
 *
 * @author xiongxiaoyang
 * @date 2026/12/03
 */
@ExtendWith(MockitoExtension.class)
class UserReadHistoryManagerTest {

    @Mock
    private StringRedisTemplate stringRedisTemplate;

    @Mock
    private UserReadHistoryMapper userReadHistoryMapper;

    @Mock
    private UserBookshelfMapper userBookshelfMapper;

    @Mock
    private HashOperations<String, Object, Object> hashOperations;

    @InjectMocks
    private UserReadHistoryManager userReadHistoryManager;

    @BeforeEach
    void setUp() {
        ReflectionTestUtils.setField(userReadHistoryManager, "batchSize", 2);
        ReflectionTestUtils.setField(userReadHistoryManager, "cacheTtlDays", 7);
    }

    @Test
    @SuppressWarnings("unchecked")
    void recordReadProgressShouldExecuteLuaScriptWithoutTouchingDb() {
        userReadHistoryManager.recordReadProgress(101L, 2001L, 3001L);

        verify(stringRedisTemplate).execute(
            any(RedisScript.class),
            eq(List.of(
                CacheConsts.USER_READ_HISTORY_HASH_KEY_PREFIX + "101",
                CacheConsts.USER_READ_HISTORY_DIRTY_KEY
            )),
            eq("2001"),
            eq("101:2001"),
            eq("3001"),
            anyString(),
            eq("604800")
        );
        verifyNoInteractions(userReadHistoryMapper, userBookshelfMapper);
    }

    @Test
    void recordReadProgressShouldIgnoreInvalidIds() {
        userReadHistoryManager.recordReadProgress(null, 1L, 2L);
        userReadHistoryManager.recordReadProgress(1L, 0L, 2L);
        userReadHistoryManager.recordReadProgress(1L, 2L, -1L);

        verifyNoInteractions(stringRedisTemplate, userReadHistoryMapper, userBookshelfMapper);
    }

    @Test
    @SuppressWarnings("unchecked")
    void recordReadProgressShouldFallbackToDbWhenRedisFailsAndSwallowDbError() {
        when(stringRedisTemplate.execute(any(RedisScript.class), anyList(),
            any(), any(), any(), any(), any()))
            .thenThrow(new RedisConnectionFailureException("Redis down"));

        userReadHistoryManager.recordReadProgress(101L, 2001L, 3001L);

        verify(userReadHistoryMapper).batchUpsert(anyList());
        verify(userBookshelfMapper).batchSyncPreContentId(anyList());

        // DB 也失败时应静默吞掉并打日志，不中断阅读主流程
        doThrow(new RuntimeException("DB timeout")).when(userReadHistoryMapper).batchUpsert(anyList());
        assertThatCode(() -> userReadHistoryManager.recordReadProgress(101L, 2001L, 3002L))
            .doesNotThrowAnyException();
    }

    @Test
    @SuppressWarnings("unchecked")
    void flushReadHistoryToDbShouldSortBatchUpsertSyncBookshelfAndDeleteTempKey() {
        when(stringRedisTemplate.execute(any(RedisScript.class), anyList())).thenReturn(1L);
        when(stringRedisTemplate.opsForHash()).thenReturn(hashOperations);
        when(hashOperations.entries(anyString())).thenReturn(Map.of(
            "20:200", "5002:1733200002000",
            "10:100", "5001:1733200001000",
            "10:300", "5003:1733200003000",
            "badField", "123:456"
        ));

        int flushed = userReadHistoryManager.flushReadHistoryToDb();

        assertThat(flushed).isEqualTo(3);

        ArgumentCaptor<List<UserReadHistory>> batchCaptor = ArgumentCaptor.forClass(List.class);
        verify(userReadHistoryMapper, times(2)).batchUpsert(batchCaptor.capture());
        verify(userBookshelfMapper, times(2)).batchSyncPreContentId(anyList());

        List<List<UserReadHistory>> batches = batchCaptor.getAllValues();
        assertThat(batches.get(0)).hasSize(2);
        assertThat(batches.get(0).get(0).getUserId()).isEqualTo(10L);
        assertThat(batches.get(0).get(0).getBookId()).isEqualTo(100L);
        assertThat(batches.get(0).get(1).getUserId()).isEqualTo(10L);
        assertThat(batches.get(0).get(1).getBookId()).isEqualTo(300L);
        assertThat(batches.get(1)).hasSize(1);
        assertThat(batches.get(1).get(0).getUserId()).isEqualTo(20L);
        assertThat(batches.get(1).get(0).getBookId()).isEqualTo(200L);

        ArgumentCaptor<List<String>> keysCaptor = ArgumentCaptor.forClass(List.class);
        verify(stringRedisTemplate).execute(any(RedisScript.class), keysCaptor.capture());
        String flushingKey = keysCaptor.getValue().get(1);
        assertThat(flushingKey).startsWith(CacheConsts.USER_READ_HISTORY_FLUSHING_KEY_PREFIX);
        verify(stringRedisTemplate).delete(flushingKey);
    }

    @Test
    @SuppressWarnings("unchecked")
    void flushReadHistoryToDbShouldRestoreRemainingRecordsWhenBatchFails() {
        when(stringRedisTemplate.execute(any(RedisScript.class), anyList())).thenReturn(1L);
        when(stringRedisTemplate.opsForHash()).thenReturn(hashOperations);
        when(hashOperations.entries(anyString())).thenReturn(Map.of(
            "10:100", "5001:1733200001000",
            "10:200", "5002:1733200002000",
            "20:300", "5003:1733200003000"
        ));
        // 第二批失败
        when(userReadHistoryMapper.batchUpsert(anyList()))
            .thenReturn(2)
            .thenThrow(new RuntimeException("Deadlock"));

        int flushed = userReadHistoryManager.flushReadHistoryToDb();

        assertThat(flushed).isEqualTo(2);
        // 第 3 条记录通过 RESTORE_DIRTY_SCRIPT 归还
        verify(stringRedisTemplate).execute(
            any(RedisScript.class),
            eq(List.of(CacheConsts.USER_READ_HISTORY_DIRTY_KEY)),
            eq("20:300"),
            eq("5003:1733200003000"),
            eq("1733200003000")
        );
    }

    @Test
    void getRealtimeProgressAndRemoveProgressShouldWorkCleanly() {
        when(stringRedisTemplate.opsForHash()).thenReturn(hashOperations);
        when(hashOperations.entries(CacheConsts.USER_READ_HISTORY_HASH_KEY_PREFIX + "10"))
            .thenReturn(Map.of(
                "100", "5001:1733200001000",
                "bad", "invalid"
            ));

        Map<Long, UserReadProgressDto> map = userReadHistoryManager.getRealtimeProgressMap(10L);
        assertThat(map).containsKey(100L);
        assertThat(map.get(100L).getPreContentId()).isEqualTo(5001L);

        userReadHistoryManager.removeProgress(10L, 100L);
        verify(hashOperations).delete(CacheConsts.USER_READ_HISTORY_HASH_KEY_PREFIX + "10", "100");
        verify(hashOperations).delete(CacheConsts.USER_READ_HISTORY_DIRTY_KEY, "10:100");
    }

    @Test
    @SuppressWarnings("unchecked")
    void flushReadHistoryToDbShouldReturnZeroWhenNoDirtyKey() {
        when(stringRedisTemplate.execute(any(RedisScript.class), anyList())).thenReturn(0L);

        assertThat(userReadHistoryManager.flushReadHistoryToDb()).isZero();
        verify(userReadHistoryMapper, never()).batchUpsert(anyList());
    }

}
