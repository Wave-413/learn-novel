package io.github.xxyopen.novel.manager.cache;

import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Expiry;
import com.github.benmanes.caffeine.cache.stats.CacheStats;
import io.github.xxyopen.novel.core.constant.CacheConsts;
import io.github.xxyopen.novel.core.constant.DatabaseConsts;
import io.github.xxyopen.novel.dao.entity.BookChapter;
import io.github.xxyopen.novel.dao.entity.BookInfo;
import io.github.xxyopen.novel.dao.mapper.BookChapterMapper;
import io.github.xxyopen.novel.dao.mapper.BookInfoMapper;
import io.github.xxyopen.novel.dto.resp.BookInfoRespDto;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.redisson.client.RedisException;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * 小说信息 缓存管理类（Caffeine L1 + Redis L2 二级缓存 + Pub/Sub 集群广播失效 + 防穿透/防击穿/防雪崩）
 *
 * @author xiongxiaoyang
 * @date 2022/5/12
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class BookInfoCacheManager {

    private static final long L1_NORMAL_TTL_NANOS = TimeUnit.MINUTES.toNanos(5);
    private static final long L1_NULL_TTL_NANOS = TimeUnit.SECONDS.toNanos(60);
    private static final long L2_NORMAL_TTL_SECONDS = 18 * 60 * 60L;
    private static final long L2_NULL_TTL_SECONDS = 60L;
    private static final int L2_NORMAL_JITTER_SECONDS = 300;
    private static final int L2_NULL_JITTER_SECONDS = 15;
    private static final long LOCK_WAIT_SECONDS = 3L;

    /**
     * 当前应用实例唯一标识，用于 Pub/Sub 广播去重（避免本机重复清理）
     */
    private static final String INSTANCE_ID = UUID.randomUUID().toString();

    private final BookInfoMapper bookInfoMapper;

    private final BookChapterMapper bookChapterMapper;

    private final StringRedisTemplate stringRedisTemplate;

    private final RedissonClient redissonClient;

    private final ObjectMapper objectMapper;

    /**
     * L1 本地 Caffeine 缓存：正常对象 5 分钟过期，空占位哨兵 60 秒过期
     */
    private final Cache<Long, CacheEntry> localCache = Caffeine.newBuilder()
        .maximumSize(500)
        .recordStats()
        .expireAfter(new Expiry<Long, CacheEntry>() {
            @Override
            public long expireAfterCreate(Long key, CacheEntry entry, long currentTime) {
                return entry.empty ? L1_NULL_TTL_NANOS : L1_NORMAL_TTL_NANOS;
            }

            @Override
            public long expireAfterUpdate(Long key, CacheEntry entry, long currentTime,
                long currentDuration) {
                return entry.empty ? L1_NULL_TTL_NANOS : L1_NORMAL_TTL_NANOS;
            }

            @Override
            public long expireAfterRead(Long key, CacheEntry entry, long currentTime,
                long currentDuration) {
                return currentDuration;
            }
        })
        .build();

    public String getInstanceId() {
        return INSTANCE_ID;
    }

    public CacheStats getLocalCacheStats() {
        return localCache.stats();
    }

    /**
     * 从二级缓存查询小说信息（L1 Caffeine -> L2 Redis -> Redisson 互斥锁 Double-Check 回源 MySQL）
     *
     * @param id 小说 ID
     * @return 小说详情 DTO；若小说不存在则返回 null（已缓存空占位防穿透）
     */
    public BookInfoRespDto getBookInfo(Long id) {
        if (id == null || id <= 0) {
            return null;
        }

        // 1. 查询 L1 本地 Caffeine
        CacheEntry l1Entry = localCache.getIfPresent(id);
        if (l1Entry != null) {
            return l1Entry.empty ? null : l1Entry.value;
        }

        try {
            // 2. 查询 L2 Redis JSON
            L2LookupResult l2Result = readFromL2(id);
            if (l2Result.hit) {
                putLocalCache(id, l2Result.value);
                return l2Result.value;
            }

            // 3. L1/L2 均未命中：使用分布式互斥锁 + Double-Check 防止热点 Key 击穿 DB
            RLock lock = redissonClient.getLock(CacheConsts.BOOK_INFO_LOAD_LOCK_PREFIX + id);
            boolean locked = false;
            try {
                locked = lock.tryLock(LOCK_WAIT_SECONDS, TimeUnit.SECONDS);
                if (!locked) {
                    log.warn("获取小说缓存回源锁超时，降级直查 DB，bookId={}", id);
                    return loadBookInfoFromDb(id);
                }

                // Double-Check L1
                CacheEntry recheckL1 = localCache.getIfPresent(id);
                if (recheckL1 != null) {
                    return recheckL1.empty ? null : recheckL1.value;
                }

                // Double-Check L2
                L2LookupResult recheckL2 = readFromL2(id);
                if (recheckL2.hit) {
                    putLocalCache(id, recheckL2.value);
                    return recheckL2.value;
                }

                // 回源查询 MySQL 并同步回填 L2 + L1（含空对象占位防穿透）
                BookInfoRespDto dbValue = loadBookInfoFromDb(id);
                writeToL2(id, dbValue);
                putLocalCache(id, dbValue);
                return dbValue;
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                log.warn("等待小说缓存回源锁被中断，bookId={}", id, ex);
                return loadBookInfoFromDb(id);
            } finally {
                if (locked && lock.isLocked() && lock.isHeldByCurrentThread()) {
                    lock.unlock();
                }
            }
        } catch (DataAccessException | RedisException ex) {
            log.warn("查询小说二级缓存异常，降级直查 MySQL 并写入本地缓存，bookId={}", id, ex);
            BookInfoRespDto fallback = loadBookInfoFromDb(id);
            putLocalCache(id, fallback);
            return fallback;
        }
    }

    /**
     * 强制回源刷新小说信息缓存，并广播集群节点清理本地 L1
     */
    public BookInfoRespDto cachePutBookInfo(Long id) {
        if (id == null || id <= 0) {
            return null;
        }
        BookInfoRespDto bookInfo = loadBookInfoFromDb(id);
        putLocalCache(id, bookInfo);
        try {
            writeToL2(id, bookInfo);
            publishEvictMessage(id);
        } catch (DataAccessException ex) {
            log.warn("刷新小说二级缓存失败，bookId={}", id, ex);
        }
        return bookInfo;
    }

    /**
     * 清除小说信息二级缓存：若处于活跃事务内，则在事务提交后执行，确保删 Redis -> 清本机 L1 -> Pub/Sub 广播集群
     */
    public void evictBookInfoCache(Long bookId) {
        if (bookId == null || bookId <= 0) {
            return;
        }
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            TransactionSynchronizationManager.registerSynchronization(
                new TransactionSynchronization() {
                    @Override
                    public void afterCommit() {
                        doEvictBookInfoCache(bookId);
                    }
                });
            return;
        }
        doEvictBookInfoCache(bookId);
    }

    /**
     * 仅清理本机 L1 Caffeine 缓存（供本机淘汰及 Pub/Sub 订阅者收到广播时调用）
     */
    public void evictLocalBookInfoCache(Long bookId) {
        if (bookId != null && bookId > 0) {
            localCache.invalidate(bookId);
        }
    }

    /**
     * 查询每个类别下最新更新的 500 个小说ID列表，并放入缓存中 1 个小时
     */
    @Cacheable(cacheManager = CacheConsts.CAFFEINE_CACHE_MANAGER,
        value = CacheConsts.LAST_UPDATE_BOOK_ID_LIST_CACHE_NAME)
    public List<Long> getLastUpdateIdList(Long categoryId) {
        QueryWrapper<BookInfo> queryWrapper = new QueryWrapper<>();
        queryWrapper.select(DatabaseConsts.CommonColumnEnum.ID.getName())
            .eq(DatabaseConsts.BookTable.COLUMN_CATEGORY_ID, categoryId)
            .gt(DatabaseConsts.BookTable.COLUMN_WORD_COUNT, 0)
            .orderByDesc(DatabaseConsts.BookTable.COLUMN_LAST_CHAPTER_UPDATE_TIME)
            .last(DatabaseConsts.SqlEnum.LIMIT_500.getSql());
        return bookInfoMapper.selectList(queryWrapper).stream().map(BookInfo::getId).toList();
    }

    private void doEvictBookInfoCache(Long bookId) {
        try {
            stringRedisTemplate.delete(buildRedisKey(bookId));
        } catch (DataAccessException ex) {
            log.error("删除小说 Redis L2 缓存失败，bookId={}", bookId, ex);
        }
        evictLocalBookInfoCache(bookId);
        try {
            publishEvictMessage(bookId);
        } catch (DataAccessException ex) {
            log.error("广播小说本地缓存失效消息失败，bookId={}", bookId, ex);
        }
    }

    private void publishEvictMessage(Long bookId) {
        stringRedisTemplate.convertAndSend(
            CacheConsts.BOOK_INFO_CACHE_EVICT_TOPIC,
            INSTANCE_ID + ":" + bookId
        );
    }

    private L2LookupResult readFromL2(Long id) {
        String raw = stringRedisTemplate.opsForValue().get(buildRedisKey(id));
        if (!StringUtils.hasText(raw)) {
            return L2LookupResult.miss();
        }
        if (CacheConsts.CACHE_NULL_VALUE.equals(raw)) {
            return L2LookupResult.hitNull();
        }
        try {
            BookInfoRespDto dto = objectMapper.readValue(raw, BookInfoRespDto.class);
            return L2LookupResult.hitValue(dto);
        } catch (JsonProcessingException ex) {
            log.warn("反序列化 L2 小说缓存失败，删除脏 Key 后回源，bookId={}", id, ex);
            stringRedisTemplate.delete(buildRedisKey(id));
            return L2LookupResult.miss();
        }
    }

    private void writeToL2(Long id, BookInfoRespDto dto) {
        String redisKey = buildRedisKey(id);
        if (dto == null) {
            long ttl = L2_NULL_TTL_SECONDS + ThreadLocalRandom.current().nextInt(L2_NULL_JITTER_SECONDS);
            stringRedisTemplate.opsForValue()
                .set(redisKey, CacheConsts.CACHE_NULL_VALUE, Duration.ofSeconds(ttl));
            return;
        }
        try {
            String json = objectMapper.writeValueAsString(dto);
            long ttl = L2_NORMAL_TTL_SECONDS + ThreadLocalRandom.current().nextInt(L2_NORMAL_JITTER_SECONDS);
            stringRedisTemplate.opsForValue().set(redisKey, json, Duration.ofSeconds(ttl));
        } catch (JsonProcessingException ex) {
            log.warn("序列化小说信息写入 Redis L2 失败，bookId={}", id, ex);
        }
    }

    private void putLocalCache(Long id, BookInfoRespDto dto) {
        localCache.put(id, dto == null ? CacheEntry.EMPTY : new CacheEntry(dto, false));
    }

    private BookInfoRespDto loadBookInfoFromDb(Long id) {
        BookInfo bookInfo = bookInfoMapper.selectById(id);
        if (bookInfo == null) {
            return null;
        }
        QueryWrapper<BookChapter> queryWrapper = new QueryWrapper<>();
        queryWrapper
            .eq(DatabaseConsts.BookChapterTable.COLUMN_BOOK_ID, id)
            .orderByAsc(DatabaseConsts.BookChapterTable.COLUMN_CHAPTER_NUM)
            .last(DatabaseConsts.SqlEnum.LIMIT_1.getSql());
        BookChapter firstBookChapter = bookChapterMapper.selectOne(queryWrapper);
        return BookInfoRespDto.builder()
            .id(bookInfo.getId())
            .bookName(bookInfo.getBookName())
            .bookDesc(bookInfo.getBookDesc())
            .bookStatus(bookInfo.getBookStatus())
            .authorId(bookInfo.getAuthorId())
            .authorName(bookInfo.getAuthorName())
            .categoryId(bookInfo.getCategoryId())
            .categoryName(bookInfo.getCategoryName())
            .commentCount(bookInfo.getCommentCount())
            .firstChapterId(firstBookChapter != null ? firstBookChapter.getId() : null)
            .lastChapterId(bookInfo.getLastChapterId())
            .picUrl(bookInfo.getPicUrl())
            .visitCount(bookInfo.getVisitCount())
            .wordCount(bookInfo.getWordCount())
            .updateTime(bookInfo.getUpdateTime())
            .build();
    }

    private String buildRedisKey(Long id) {
        return CacheConsts.BOOK_INFO_REDIS_KEY_PREFIX + id;
    }

    private static final class CacheEntry {
        private static final CacheEntry EMPTY = new CacheEntry(null, true);
        private final BookInfoRespDto value;
        private final boolean empty;

        private CacheEntry(BookInfoRespDto value, boolean empty) {
            this.value = value;
            this.empty = empty;
        }
    }

    private static final class L2LookupResult {
        private static final L2LookupResult MISS = new L2LookupResult(false, null);
        private static final L2LookupResult HIT_NULL = new L2LookupResult(true, null);
        private final boolean hit;
        private final BookInfoRespDto value;

        private L2LookupResult(boolean hit, BookInfoRespDto value) {
            this.hit = hit;
            this.value = value;
        }

        private static L2LookupResult miss() {
            return MISS;
        }

        private static L2LookupResult hitNull() {
            return HIT_NULL;
        }

        private static L2LookupResult hitValue(BookInfoRespDto value) {
            return new L2LookupResult(true, value);
        }
    }

}
