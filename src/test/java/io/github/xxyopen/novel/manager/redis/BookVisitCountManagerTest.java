package io.github.xxyopen.novel.manager.redis;

import io.github.xxyopen.novel.core.constant.CacheConsts;
import io.github.xxyopen.novel.dao.entity.BookInfo;
import io.github.xxyopen.novel.dao.mapper.BookInfoMapper;
import io.github.xxyopen.novel.dto.BookVisitCountDeltaDto;
import io.github.xxyopen.novel.dto.resp.BookRankRespDto;
import io.github.xxyopen.novel.manager.cache.BookRankCacheManager;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.DefaultTypedTuple;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.LocalDateTime;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * {@link BookVisitCountManager} 单元测试
 *
 * @author xiongxiaoyang
 * @date 2026/12/01
 */
@ExtendWith(MockitoExtension.class)
class BookVisitCountManagerTest {

    @Mock
    private StringRedisTemplate stringRedisTemplate;

    @Mock
    private BookInfoMapper bookInfoMapper;

    @Mock
    private BookRankCacheManager bookRankCacheManager;

    @Mock
    private RedissonClient redissonClient;

    @Mock
    private RLock rLock;

    @Mock
    private HashOperations<String, Object, Object> hashOperations;

    @Mock
    private ZSetOperations<String, String> zSetOperations;

    @InjectMocks
    private BookVisitCountManager bookVisitCountManager;

    @BeforeEach
    void setUp() {
        ReflectionTestUtils.setField(bookVisitCountManager, "batchSize", 2);
        ReflectionTestUtils.setField(bookVisitCountManager, "rankInitSize", 10);
    }

    /**
     * 1. 正常点击：应调用 Lua 脚本将增量写入 Redis，而不直接更新 MySQL
     */
    @Test
    @SuppressWarnings("unchecked")
    void incrementVisitCountShouldExecuteLuaScript() {
        bookVisitCountManager.incrementVisitCount(1001L);

        verify(stringRedisTemplate).execute(
            any(RedisScript.class),
            eq(List.of(CacheConsts.BOOK_VISIT_COUNT_DELTA_KEY, CacheConsts.BOOK_VISIT_RANK_ZSET_KEY)),
            eq("1001"),
            eq("1")
        );
        verify(bookInfoMapper, never()).addVisitCount(anyLong());
    }

    /**
     * 2. 边界参数：null 或非正数 bookId 应直接忽略
     */
    @Test
    void incrementVisitCountShouldIgnoreInvalidBookId() {
        bookVisitCountManager.incrementVisitCount(null);
        bookVisitCountManager.incrementVisitCount(0L);
        bookVisitCountManager.incrementVisitCount(-5L);

        verifyNoInteractions(stringRedisTemplate, bookInfoMapper);
    }

    /**
     * 3. 故障降级：Redis 连接异常时应降级直写 MySQL
     */
    @Test
    @SuppressWarnings("unchecked")
    void incrementVisitCountShouldFallbackToDbWhenRedisFails() {
        when(stringRedisTemplate.execute(any(RedisScript.class), anyList(), any(), any()))
            .thenThrow(new RedisConnectionFailureException("Redis down"));

        bookVisitCountManager.incrementVisitCount(1001L);

        verify(bookInfoMapper).addVisitCount(1001L);
    }

    /**
     * 4. 空快照：主增量 Key 不存在（Lua 返回 0）时应直接返回 0，不触达 DB
     */
    @Test
    @SuppressWarnings("unchecked")
    void flushVisitCountToDbShouldReturnZeroWhenDeltaKeyAbsent() {
        when(stringRedisTemplate.execute(any(RedisScript.class), anyList())).thenReturn(0L);

        int flushed = bookVisitCountManager.flushVisitCountToDb();

        assertThat(flushed).isZero();
        verifyNoInteractions(bookInfoMapper);
    }

    /**
     * 5. 正常刷盘：应按 bookId 升序分批批量更新 DB、回填 ZSet 并清理临时快照 Key
     */
    @Test
    @SuppressWarnings("unchecked")
    void flushVisitCountToDbShouldSortBatchUpdateSyncZSetAndDeleteTempKey() {
        when(stringRedisTemplate.execute(any(RedisScript.class), anyList())).thenReturn(1L);
        when(stringRedisTemplate.opsForHash()).thenReturn(hashOperations);
        when(stringRedisTemplate.opsForZSet()).thenReturn(zSetOperations);
        when(stringRedisTemplate.hasKey(CacheConsts.BOOK_VISIT_RANK_ZSET_KEY)).thenReturn(true);

        ArgumentCaptor<List<String>> keysCaptor = ArgumentCaptor.forClass(List.class);
        when(hashOperations.entries(any())).thenReturn(Map.of(
            "300", "5",
            "100", "12",
            "200", "8",
            "badKey", "1"
        ));

        BookInfo b100 = buildBookInfo(100L, 112L, 5000);
        BookInfo b200 = buildBookInfo(200L, 208L, 3000);
        BookInfo b300 = buildBookInfo(300L, 305L, 2000);
        when(bookInfoMapper.selectBatchIds(List.of(100L, 200L))).thenReturn(List.of(b100, b200));
        when(bookInfoMapper.selectBatchIds(List.of(300L))).thenReturn(List.of(b300));

        int flushed = bookVisitCountManager.flushVisitCountToDb();

        assertThat(flushed).isEqualTo(3);

        // 验证按 batchSize=2 分为两批，且严格按 bookId 升序排列
        ArgumentCaptor<List<BookVisitCountDeltaDto>> batchCaptor = ArgumentCaptor.forClass(List.class);
        verify(bookInfoMapper, times(2)).batchAddVisitCount(batchCaptor.capture());
        List<List<BookVisitCountDeltaDto>> capturedBatches = batchCaptor.getAllValues();
        assertThat(capturedBatches.get(0)).containsExactly(
            new BookVisitCountDeltaDto(100L, 12L),
            new BookVisitCountDeltaDto(200L, 8L)
        );
        assertThat(capturedBatches.get(1)).containsExactly(
            new BookVisitCountDeltaDto(300L, 5L)
        );

        // 验证两批都同步写入了实时榜 ZSet
        verify(zSetOperations, times(2)).add(eq(CacheConsts.BOOK_VISIT_RANK_ZSET_KEY), anySet());

        // 验证临时快照 Key 已被清理
        verify(stringRedisTemplate).execute(any(RedisScript.class), keysCaptor.capture());
        String tempKey = keysCaptor.getValue().get(1);
        assertThat(tempKey).startsWith(CacheConsts.BOOK_VISIT_COUNT_FLUSHING_KEY_PREFIX);
        verify(stringRedisTemplate).delete(tempKey);
    }

    /**
     * 6. 刷盘异常补偿：DB 更新失败时应将失败及未处理批次的增量全部归还主 Hash，不丢数
     */
    @Test
    @SuppressWarnings("unchecked")
    void flushVisitCountToDbShouldRestoreDeltasWhenDbFails() {
        when(stringRedisTemplate.execute(any(RedisScript.class), anyList())).thenReturn(1L);
        when(stringRedisTemplate.opsForHash()).thenReturn(hashOperations);
        when(hashOperations.entries(any())).thenReturn(Map.of(
            "100", "10",
            "200", "20",
            "300", "30"
        ));
        doThrow(new RuntimeException("MySQL timeout"))
            .when(bookInfoMapper).batchAddVisitCount(anyList());

        int flushed = bookVisitCountManager.flushVisitCountToDb();

        assertThat(flushed).isZero();
        verify(hashOperations).increment(CacheConsts.BOOK_VISIT_COUNT_DELTA_KEY, "100", 10L);
        verify(hashOperations).increment(CacheConsts.BOOK_VISIT_COUNT_DELTA_KEY, "200", 20L);
        verify(hashOperations).increment(CacheConsts.BOOK_VISIT_COUNT_DELTA_KEY, "300", 30L);
        verify(stringRedisTemplate).delete(any(String.class));
    }

    /**
     * 7. 实时点击榜：验证严格按 ZSet 排名顺序返回；ZSet 为空触发加锁冷启动预热；Redis 异常降级原有缓存
     */
    @Test
    @SuppressWarnings("unchecked")
    void listVisitRankBooksShouldPreserveOrderPreheatOnEmptyAndFallbackOnError()
        throws InterruptedException {
        when(stringRedisTemplate.opsForZSet()).thenReturn(zSetOperations);

        // (a) 命中 ZSet 时应按 reverseRangeWithScores 的排名顺序返回，并优先透传 ZSet 实时分值
        Set<ZSetOperations.TypedTuple<String>> orderedTuples = new LinkedHashSet<>(List.of(
            new DefaultTypedTuple<>("2", 520.0),
            new DefaultTypedTuple<>("1", 105.0)
        ));
        when(zSetOperations.reverseRangeWithScores(CacheConsts.BOOK_VISIT_RANK_ZSET_KEY, 0, 29L))
            .thenReturn(orderedTuples);
        BookInfo book1 = buildBookInfo(1L, 100L, 1000);
        BookInfo book2 = buildBookInfo(2L, 500L, 2000);
        when(bookInfoMapper.selectBatchIds(List.of(2L, 1L))).thenReturn(List.of(book1, book2));

        List<BookRankRespDto> rankList = bookVisitCountManager.listVisitRankBooks(30);
        assertThat(rankList).extracting(BookRankRespDto::getId).containsExactly(2L, 1L);
        assertThat(rankList).extracting(BookRankRespDto::getVisitCount).containsExactly(520L, 105L);

        // (b) ZSet 为空时触发分布式锁 + Double-Check 冷启动从 MySQL 加载预热
        when(zSetOperations.reverseRangeWithScores(CacheConsts.BOOK_VISIT_RANK_ZSET_KEY, 0, 29L))
            .thenReturn(Collections.emptySet())
            .thenReturn(orderedTuples);
        when(redissonClient.getLock(CacheConsts.BOOK_VISIT_RANK_INIT_LOCK_KEY)).thenReturn(rLock);
        when(rLock.tryLock(3L, TimeUnit.SECONDS)).thenReturn(true);
        when(rLock.isLocked()).thenReturn(true);
        when(rLock.isHeldByCurrentThread()).thenReturn(true);
        when(zSetOperations.size(CacheConsts.BOOK_VISIT_RANK_ZSET_KEY)).thenReturn(0L);
        when(bookInfoMapper.selectList(any())).thenReturn(List.of(book2, book1));

        List<BookRankRespDto> preheatedList = bookVisitCountManager.listVisitRankBooks(30);
        assertThat(preheatedList).extracting(BookRankRespDto::getId).containsExactly(2L, 1L);
        verify(zSetOperations).add(eq(CacheConsts.BOOK_VISIT_RANK_ZSET_KEY), anySet());
        verify(rLock).unlock();

        // (c) Redis 异常时降级回 BookRankCacheManager
        when(zSetOperations.reverseRangeWithScores(CacheConsts.BOOK_VISIT_RANK_ZSET_KEY, 0, 29L))
            .thenThrow(new QueryTimeoutException("Redis timeout"));
        BookRankRespDto fallbackDto = new BookRankRespDto();
        fallbackDto.setId(99L);
        when(bookRankCacheManager.listVisitRankBooks()).thenReturn(List.of(fallbackDto));

        List<BookRankRespDto> fallbackResult = bookVisitCountManager.listVisitRankBooks(30);
        assertThat(fallbackResult).extracting(BookRankRespDto::getId).containsExactly(99L);
    }

    /**
     * 8. 边界保护：实时榜尚未初始化时，刷盘应跳过局部 ZADD，避免阻塞后续 Top N 全量预热
     */
    @Test
    @SuppressWarnings("unchecked")
    void flushVisitCountToDbShouldSkipZSetSyncWhenRankNotInitialized() {
        when(stringRedisTemplate.execute(any(RedisScript.class), anyList())).thenReturn(1L);
        when(stringRedisTemplate.opsForHash()).thenReturn(hashOperations);
        when(stringRedisTemplate.hasKey(CacheConsts.BOOK_VISIT_RANK_ZSET_KEY)).thenReturn(false);
        when(hashOperations.entries(any())).thenReturn(Map.of("100", "5"));

        int flushed = bookVisitCountManager.flushVisitCountToDb();

        assertThat(flushed).isEqualTo(1);
        verify(bookInfoMapper).batchAddVisitCount(List.of(new BookVisitCountDeltaDto(100L, 5L)));
        verify(bookInfoMapper, never()).selectBatchIds(anyList());
        verify(zSetOperations, never()).add(any(), anySet());
    }

    /**
     * 9. 并发防击穿：抢到冷启动锁后 Double-Check 发现 ZSet 已被前序线程预热，应跳过 DB 查询
     */
    @Test
    void listVisitRankBooksShouldSkipDbOnDoubleCheckHit() throws InterruptedException {
        when(stringRedisTemplate.opsForZSet()).thenReturn(zSetOperations);
        Set<ZSetOperations.TypedTuple<String>> orderedTuples = new LinkedHashSet<>(
            List.of(new DefaultTypedTuple<>("2", 500.0)));
        when(zSetOperations.reverseRangeWithScores(CacheConsts.BOOK_VISIT_RANK_ZSET_KEY, 0, 29L))
            .thenReturn(Collections.emptySet())
            .thenReturn(orderedTuples);
        when(redissonClient.getLock(CacheConsts.BOOK_VISIT_RANK_INIT_LOCK_KEY)).thenReturn(rLock);
        when(rLock.tryLock(3L, TimeUnit.SECONDS)).thenReturn(true);
        when(rLock.isLocked()).thenReturn(true);
        when(rLock.isHeldByCurrentThread()).thenReturn(true);
        when(zSetOperations.size(CacheConsts.BOOK_VISIT_RANK_ZSET_KEY)).thenReturn(10L);
        when(bookInfoMapper.selectBatchIds(List.of(2L))).thenReturn(List.of(buildBookInfo(2L, 500L, 2000)));

        List<BookRankRespDto> result = bookVisitCountManager.listVisitRankBooks(30);

        assertThat(result).extracting(BookRankRespDto::getId).containsExactly(2L);
        verify(bookInfoMapper, never()).selectList(any());
        verify(rLock).unlock();
    }

    private BookInfo buildBookInfo(Long id, Long visitCount, int wordCount) {
        BookInfo bookInfo = new BookInfo();
        bookInfo.setId(id);
        bookInfo.setCategoryId(1L);
        bookInfo.setCategoryName("玄幻奇幻");
        bookInfo.setBookName("测试小说-" + id);
        bookInfo.setAuthorName("测试作者");
        bookInfo.setPicUrl("/pic/" + id + ".png");
        bookInfo.setBookDesc("简介");
        bookInfo.setLastChapterName("第1章");
        bookInfo.setLastChapterUpdateTime(LocalDateTime.now());
        bookInfo.setWordCount(wordCount);
        bookInfo.setVisitCount(visitCount);
        return bookInfo;
    }

}
