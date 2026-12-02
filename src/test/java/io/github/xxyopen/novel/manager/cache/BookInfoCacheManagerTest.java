package io.github.xxyopen.novel.manager.cache;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.github.xxyopen.novel.core.constant.CacheConsts;
import io.github.xxyopen.novel.dao.entity.BookChapter;
import io.github.xxyopen.novel.dao.entity.BookInfo;
import io.github.xxyopen.novel.dao.mapper.BookChapterMapper;
import io.github.xxyopen.novel.dao.mapper.BookInfoMapper;
import io.github.xxyopen.novel.dto.resp.BookInfoRespDto;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.connection.DefaultMessage;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * {@link BookInfoCacheManager} 与 {@link BookInfoCacheEvictSubscriber} 单元测试
 *
 * @author xiongxiaoyang
 * @date 2026/12/02
 */
@ExtendWith(MockitoExtension.class)
class BookInfoCacheManagerTest {

    @Mock
    private BookInfoMapper bookInfoMapper;

    @Mock
    private BookChapterMapper bookChapterMapper;

    @Mock
    private StringRedisTemplate stringRedisTemplate;

    @Mock
    private RedissonClient redissonClient;

    @Mock
    private ValueOperations<String, String> valueOperations;

    @Mock
    private RLock rLock;

    private ObjectMapper objectMapper;

    private BookInfoCacheManager bookInfoCacheManager;

    private BookInfoCacheEvictSubscriber subscriber;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
        bookInfoCacheManager = new BookInfoCacheManager(
            bookInfoMapper, bookChapterMapper, stringRedisTemplate, redissonClient, objectMapper);
        subscriber = new BookInfoCacheEvictSubscriber(bookInfoCacheManager);
    }

    /**
     * 1. L2 Redis 命中后应回填 L1，后续高频读取直接命中 L1（零 Redis、零 DB）
     */
    @Test
    void getBookInfoShouldHitL2ThenServeFromL1WithoutDb() throws Exception {
        BookInfoRespDto cachedDto = buildRespDto(100L, 1001L);
        String json = objectMapper.writeValueAsString(cachedDto);
        when(stringRedisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(CacheConsts.BOOK_INFO_REDIS_KEY_PREFIX + 100L)).thenReturn(json);

        BookInfoRespDto first = bookInfoCacheManager.getBookInfo(100L);
        assertThat(first).isNotNull();
        assertThat(first.getBookName()).isEqualTo("测试小说-100");

        for (int i = 0; i < 10; i++) {
            BookInfoRespDto subsequent = bookInfoCacheManager.getBookInfo(100L);
            assertThat(subsequent).isNotNull();
            assertThat(subsequent.getId()).isEqualTo(100L);
        }

        verify(valueOperations, times(1)).get(CacheConsts.BOOK_INFO_REDIS_KEY_PREFIX + 100L);
        verifyNoInteractions(bookInfoMapper, bookChapterMapper, redissonClient);
    }

    /**
     * 2. 缓存穿透防护：非法 ID 仅回源 DB 1 次并缓存空占位，后续 50 次请求全部在 L1 拦截
     */
    @Test
    void getBookInfoShouldCacheNullSentinelAndPreventPenetration() throws InterruptedException {
        Long invalidId = 999999999L;
        String redisKey = CacheConsts.BOOK_INFO_REDIS_KEY_PREFIX + invalidId;
        when(stringRedisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(redisKey)).thenReturn(null);
        when(redissonClient.getLock(CacheConsts.BOOK_INFO_LOAD_LOCK_PREFIX + invalidId))
            .thenReturn(rLock);
        when(rLock.tryLock(3L, TimeUnit.SECONDS)).thenReturn(true);
        when(rLock.isLocked()).thenReturn(true);
        when(rLock.isHeldByCurrentThread()).thenReturn(true);
        when(bookInfoMapper.selectById(invalidId)).thenReturn(null);

        assertThat(bookInfoCacheManager.getBookInfo(invalidId)).isNull();
        for (int i = 0; i < 50; i++) {
            assertThat(bookInfoCacheManager.getBookInfo(invalidId)).isNull();
        }

        verify(bookInfoMapper, times(1)).selectById(invalidId);
        verify(valueOperations).set(eq(redisKey), eq(CacheConsts.CACHE_NULL_VALUE), any(Duration.class));
        verify(rLock).unlock();
    }

    /**
     * 3. 互斥锁 Double-Check 防击穿：抢到锁后发现 L2 已被前序线程回填，应跳过 DB 查询并释放锁
     */
    @Test
    void getBookInfoShouldSkipDbOnDoubleCheckHitUnderLock() throws Exception {
        Long bookId = 200L;
        String redisKey = CacheConsts.BOOK_INFO_REDIS_KEY_PREFIX + bookId;
        String json = objectMapper.writeValueAsString(buildRespDto(bookId, 2001L));

        when(stringRedisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(redisKey)).thenReturn(null).thenReturn(json);
        when(redissonClient.getLock(CacheConsts.BOOK_INFO_LOAD_LOCK_PREFIX + bookId))
            .thenReturn(rLock);
        when(rLock.tryLock(3L, TimeUnit.SECONDS)).thenReturn(true);
        when(rLock.isLocked()).thenReturn(true);
        when(rLock.isHeldByCurrentThread()).thenReturn(true);

        BookInfoRespDto result = bookInfoCacheManager.getBookInfo(bookId);

        assertThat(result).isNotNull();
        assertThat(result.getId()).isEqualTo(bookId);
        verifyNoInteractions(bookInfoMapper, bookChapterMapper);
        verify(rLock).unlock();
    }

    /**
     * 4. 缓存淘汰：应按 删 Redis L2 -> 清本机 L1 -> Pub/Sub 广播 顺序执行
     */
    @Test
    void evictBookInfoCacheShouldDeleteL2EvictL1AndBroadcast() throws Exception {
        Long bookId = 300L;
        String redisKey = CacheConsts.BOOK_INFO_REDIS_KEY_PREFIX + bookId;
        String json = objectMapper.writeValueAsString(buildRespDto(bookId, 3001L));
        when(stringRedisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(redisKey)).thenReturn(json);

        // 先预热 L1
        assertThat(bookInfoCacheManager.getBookInfo(bookId)).isNotNull();

        bookInfoCacheManager.evictBookInfoCache(bookId);

        InOrder order = inOrder(stringRedisTemplate);
        order.verify(stringRedisTemplate).delete(redisKey);
        order.verify(stringRedisTemplate).convertAndSend(
            CacheConsts.BOOK_INFO_CACHE_EVICT_TOPIC,
            bookInfoCacheManager.getInstanceId() + ":" + bookId
        );

        // L1 已被清理，再次查询应重新访问 Redis L2
        bookInfoCacheManager.getBookInfo(bookId);
        verify(valueOperations, times(2)).get(redisKey);
    }

    /**
     * 5. Pub/Sub 广播订阅：应忽略本机广播，但对异机广播和纯 bookId 消息执行 L1 失效
     */
    @Test
    void subscriberShouldIgnoreSelfAndEvictForRemoteOrCliMessages() throws Exception {
        when(stringRedisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(CacheConsts.BOOK_INFO_REDIS_KEY_PREFIX + 100L))
            .thenReturn(objectMapper.writeValueAsString(buildRespDto(100L, 1001L)));
        when(valueOperations.get(CacheConsts.BOOK_INFO_REDIS_KEY_PREFIX + 200L))
            .thenReturn(objectMapper.writeValueAsString(buildRespDto(200L, 2001L)));

        // 预热 L1
        bookInfoCacheManager.getBookInfo(100L);
        bookInfoCacheManager.getBookInfo(200L);

        byte[] topicBytes = CacheConsts.BOOK_INFO_CACHE_EVICT_TOPIC.getBytes(StandardCharsets.UTF_8);

        // 本机 instanceId 消息应忽略，100 仍命中 L1
        subscriber.onMessage(new DefaultMessage(topicBytes,
            (bookInfoCacheManager.getInstanceId() + ":100").getBytes(StandardCharsets.UTF_8)), null);
        bookInfoCacheManager.getBookInfo(100L);
        verify(valueOperations, times(1)).get(CacheConsts.BOOK_INFO_REDIS_KEY_PREFIX + 100L);

        // 异机 instanceId 消息应清理 L1，再查 100 会触发第 2 次 Redis 读取
        subscriber.onMessage(new DefaultMessage(topicBytes,
            "remote-node-id:100".getBytes(StandardCharsets.UTF_8)), null);
        bookInfoCacheManager.getBookInfo(100L);
        verify(valueOperations, times(2)).get(CacheConsts.BOOK_INFO_REDIS_KEY_PREFIX + 100L);

        // 纯 bookId 消息（如 redis-cli PUBLISH）也应清理 L1
        subscriber.onMessage(new DefaultMessage(topicBytes,
            "200".getBytes(StandardCharsets.UTF_8)), null);
        bookInfoCacheManager.getBookInfo(200L);
        verify(valueOperations, times(2)).get(CacheConsts.BOOK_INFO_REDIS_KEY_PREFIX + 200L);
    }

    /**
     * 6. 边界与降级：新书无首章不抛 NPE；Redis 故障时降级查 DB 并写入 L1
     */
    @Test
    void getBookInfoShouldHandleMissingFirstChapterAndFallbackWhenRedisDown() {
        Long bookId = 400L;
        BookInfo bookInfo = new BookInfo();
        bookInfo.setId(bookId);
        bookInfo.setBookName("新书无章节");
        bookInfo.setBookDesc("简介");
        bookInfo.setBookStatus(0);
        bookInfo.setAuthorId(1L);
        bookInfo.setAuthorName("作者");
        bookInfo.setCategoryId(1L);
        bookInfo.setCategoryName("奇幻");
        bookInfo.setCommentCount(0);
        bookInfo.setLastChapterId(0L);
        bookInfo.setPicUrl("/cover.png");
        bookInfo.setVisitCount(0L);
        bookInfo.setWordCount(0);

        when(stringRedisTemplate.opsForValue()).thenThrow(new RedisConnectionFailureException("Redis down"));
        when(bookInfoMapper.selectById(bookId)).thenReturn(bookInfo);
        when(bookChapterMapper.selectOne(any())).thenReturn(null);

        BookInfoRespDto first = bookInfoCacheManager.getBookInfo(bookId);
        BookInfoRespDto second = bookInfoCacheManager.getBookInfo(bookId);

        assertThat(first).isNotNull();
        assertThat(first.getFirstChapterId()).isNull();
        assertThat(second).isNotNull();
        // 第二次应直接命中 L1，不重复打 DB
        verify(bookInfoMapper, times(1)).selectById(bookId);
    }

    private BookInfoRespDto buildRespDto(Long id, Long firstChapterId) {
        return BookInfoRespDto.builder()
            .id(id)
            .bookName("测试小说-" + id)
            .bookDesc("测试简介")
            .bookStatus(0)
            .authorId(10L)
            .authorName("测试作家")
            .categoryId(1L)
            .categoryName("玄幻奇幻")
            .commentCount(5)
            .firstChapterId(firstChapterId)
            .lastChapterId(firstChapterId)
            .picUrl("/pic.jpg")
            .visitCount(100L)
            .wordCount(5000)
            .updateTime(LocalDateTime.of(2026, 12, 2, 10, 0))
            .build();
    }

}
