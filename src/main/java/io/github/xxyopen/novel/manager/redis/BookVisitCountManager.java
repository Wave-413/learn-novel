package io.github.xxyopen.novel.manager.redis;

import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import io.github.xxyopen.novel.core.constant.CacheConsts;
import io.github.xxyopen.novel.core.constant.DatabaseConsts;
import io.github.xxyopen.novel.dao.entity.BookInfo;
import io.github.xxyopen.novel.dao.mapper.BookInfoMapper;
import io.github.xxyopen.novel.dto.BookVisitCountDeltaDto;
import io.github.xxyopen.novel.dto.resp.BookRankRespDto;
import io.github.xxyopen.novel.manager.cache.BookRankCacheManager;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.redisson.client.RedisException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.DefaultTypedTuple;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;
import org.springframework.util.CollectionUtils;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * 小说点击量缓冲写合并与实时点击榜 管理类
 *
 * @author xiongxiaoyang
 * @date 2026/12/01
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class BookVisitCountManager {

    private static final int DEFAULT_BATCH_SIZE = 100;
    private static final int DEFAULT_RANK_INIT_SIZE = 100;
    private static final int DEFAULT_TOP_N = 30;

    /**
     * 原子累加点击量：
     * 1. HINCRBY 写入增量缓冲 Hash（待批量刷盘）
     * 2. 若实时榜 ZSet 已存在且该书已在榜中，则同步 ZINCRBY 实时更新榜内分数
     */
    private static final DefaultRedisScript<Long> INCREMENT_VISIT_SCRIPT = new DefaultRedisScript<>(
        """
            redis.call('HINCRBY', KEYS[1], ARGV[1], tonumber(ARGV[2]))
            if redis.call('EXISTS', KEYS[2]) == 1 and redis.call('ZSCORE', KEYS[2], ARGV[1]) then
                redis.call('ZINCRBY', KEYS[2], tonumber(ARGV[2]), ARGV[1])
            end
            return 1
            """,
        Long.class
    );

    /**
     * 若主增量 Hash 存在，则原子重命名为临时快照 Key，避免刷盘期间丢失并发写入或重复刷盘
     */
    private static final DefaultRedisScript<Long> RENAME_IF_EXISTS_SCRIPT = new DefaultRedisScript<>(
        """
            if redis.call('EXISTS', KEYS[1]) == 0 then
                return 0
            end
            redis.call('RENAME', KEYS[1], KEYS[2])
            return 1
            """,
        Long.class
    );

    private final StringRedisTemplate stringRedisTemplate;

    private final BookInfoMapper bookInfoMapper;

    private final BookRankCacheManager bookRankCacheManager;

    private final RedissonClient redissonClient;

    @Value("${novel.visit-count.batch-size:100}")
    private int batchSize = DEFAULT_BATCH_SIZE;

    @Value("${novel.visit-count.rank-init-size:100}")
    private int rankInitSize = DEFAULT_RANK_INIT_SIZE;

    /**
     * 累加小说点击量（Redis 写合并，Redis 异常时自动降级直写 MySQL）
     *
     * @param bookId 小说ID
     */
    public void incrementVisitCount(Long bookId) {
        if (bookId == null || bookId <= 0) {
            return;
        }
        try {
            stringRedisTemplate.execute(
                INCREMENT_VISIT_SCRIPT,
                List.of(CacheConsts.BOOK_VISIT_COUNT_DELTA_KEY, CacheConsts.BOOK_VISIT_RANK_ZSET_KEY),
                String.valueOf(bookId),
                "1"
            );
        } catch (DataAccessException ex) {
            log.warn("Redis 累加点击量失败，降级直写 MySQL，bookId={}", bookId, ex);
            bookInfoMapper.addVisitCount(bookId);
        }
    }

    /**
     * 将 Redis 中缓冲的点击增量原子切换快照后批量刷盘至 MySQL，并同步刷新实时点击榜 ZSet
     *
     * @return 成功落库的书籍数量
     */
    public int flushVisitCountToDb() {
        String flushingKey = CacheConsts.BOOK_VISIT_COUNT_FLUSHING_KEY_PREFIX + UUID.randomUUID();
        Long renamed = stringRedisTemplate.execute(
            RENAME_IF_EXISTS_SCRIPT,
            List.of(CacheConsts.BOOK_VISIT_COUNT_DELTA_KEY, flushingKey)
        );
        if (!Objects.equals(renamed, 1L)) {
            return 0;
        }

        int flushedBookCount = 0;
        try {
            Map<Object, Object> rawEntries = stringRedisTemplate.opsForHash().entries(flushingKey);
            List<BookVisitCountDeltaDto> deltas = parseAndSortDeltas(rawEntries);
            if (deltas.isEmpty()) {
                return 0;
            }

            int effectiveBatchSize = batchSize > 0 ? batchSize : DEFAULT_BATCH_SIZE;
            for (int start = 0; start < deltas.size(); start += effectiveBatchSize) {
                int end = Math.min(start + effectiveBatchSize, deltas.size());
                List<BookVisitCountDeltaDto> batch = deltas.subList(start, end);
                try {
                    bookInfoMapper.batchAddVisitCount(batch);
                    flushedBookCount += batch.size();
                    syncBatchToRankZSet(batch);
                } catch (Exception ex) {
                    log.error("批量刷盘点击量到 MySQL 失败，准备归还剩余增量到主 Hash，失败批次起始下标={}",
                        start, ex);
                    restoreDeltasToMainKey(deltas.subList(start, deltas.size()));
                    break;
                }
            }
            return flushedBookCount;
        } finally {
            try {
                stringRedisTemplate.delete(flushingKey);
            } catch (DataAccessException ex) {
                log.error("清理点击量临时快照 Key 失败，flushingKey={}", flushingKey, ex);
            }
        }
    }

    /**
     * 查询实时点击榜（ZSet 优先，冷启动自动预热，Redis 异常时降级回原有缓存方案）
     *
     * @param topN 返回榜首数量
     * @return 按点击量倒序排列的榜单列表
     */
    public List<BookRankRespDto> listVisitRankBooks(int topN) {
        int limit = topN > 0 ? topN : DEFAULT_TOP_N;
        try {
            ZSetOperations<String, String> zSetOps = stringRedisTemplate.opsForZSet();
            Set<ZSetOperations.TypedTuple<String>> topTuples = zSetOps.reverseRangeWithScores(
                CacheConsts.BOOK_VISIT_RANK_ZSET_KEY, 0, limit - 1L);
            if (CollectionUtils.isEmpty(topTuples)) {
                initVisitRankZSet();
                topTuples = zSetOps.reverseRangeWithScores(
                    CacheConsts.BOOK_VISIT_RANK_ZSET_KEY, 0, limit - 1L);
            }
            if (CollectionUtils.isEmpty(topTuples)) {
                return Collections.emptyList();
            }

            List<Long> orderedBookIds = new ArrayList<>(topTuples.size());
            Map<Long, Long> liveVisitCountMap = new HashMap<>(topTuples.size());
            for (ZSetOperations.TypedTuple<String> tuple : topTuples) {
                if (tuple == null || tuple.getValue() == null) {
                    continue;
                }
                try {
                    Long bookId = Long.parseLong(tuple.getValue());
                    orderedBookIds.add(bookId);
                    if (tuple.getScore() != null) {
                        liveVisitCountMap.put(bookId, Math.round(tuple.getScore()));
                    }
                } catch (NumberFormatException ignored) {
                    log.warn("实时点击榜中存在非法 bookId 成员: {}", tuple.getValue());
                }
            }
            if (orderedBookIds.isEmpty()) {
                return Collections.emptyList();
            }

            List<BookInfo> bookInfos = bookInfoMapper.selectBatchIds(orderedBookIds);
            if (CollectionUtils.isEmpty(bookInfos)) {
                return Collections.emptyList();
            }
            Map<Long, BookInfo> bookInfoMap = bookInfos.stream()
                .collect(Collectors.toMap(BookInfo::getId, Function.identity(), (a, b) -> a));

            List<BookRankRespDto> result = new ArrayList<>(orderedBookIds.size());
            for (Long bookId : orderedBookIds) {
                BookInfo bookInfo = bookInfoMap.get(bookId);
                if (bookInfo != null) {
                    BookRankRespDto dto = toBookRankRespDto(bookInfo);
                    Long liveScore = liveVisitCountMap.get(bookId);
                    if (liveScore != null) {
                        dto.setVisitCount(liveScore);
                    }
                    result.add(dto);
                }
            }
            return result;
        } catch (DataAccessException | RedisException ex) {
            log.warn("从 Redis 实时点击榜读取失败，降级使用 BookRankCacheManager", ex);
            return bookRankCacheManager.listVisitRankBooks();
        }
    }

    /**
     * 冷启动时使用 Redisson 分布式锁 + Double-Check 从 MySQL 加载 Top N 书籍预热到实时点击榜 ZSet，
     * 避免并发冷启动时大量请求同时回源击穿 MySQL
     */
    private void initVisitRankZSet() {
        RLock lock = redissonClient.getLock(CacheConsts.BOOK_VISIT_RANK_INIT_LOCK_KEY);
        boolean locked = false;
        try {
            locked = lock.tryLock(3L, TimeUnit.SECONDS);
            if (!locked) {
                log.warn("获取实时点击榜冷启动预热锁超时，跳过本次预热");
                return;
            }
            Long existingSize = stringRedisTemplate.opsForZSet()
                .size(CacheConsts.BOOK_VISIT_RANK_ZSET_KEY);
            if (existingSize != null && existingSize > 0) {
                return;
            }
            int initSize = rankInitSize > 0 ? rankInitSize : DEFAULT_RANK_INIT_SIZE;
            QueryWrapper<BookInfo> queryWrapper = new QueryWrapper<>();
            queryWrapper.gt(DatabaseConsts.BookTable.COLUMN_WORD_COUNT, 0)
                .orderByDesc(DatabaseConsts.BookTable.COLUMN_VISIT_COUNT)
                .last("limit " + initSize);
            List<BookInfo> topBooks = bookInfoMapper.selectList(queryWrapper);
            if (CollectionUtils.isEmpty(topBooks)) {
                return;
            }
            Set<ZSetOperations.TypedTuple<String>> tuples = new HashSet<>(topBooks.size());
            for (BookInfo book : topBooks) {
                if (book.getId() != null && book.getVisitCount() != null) {
                    tuples.add(new DefaultTypedTuple<>(
                        String.valueOf(book.getId()), book.getVisitCount().doubleValue()));
                }
            }
            if (!tuples.isEmpty()) {
                stringRedisTemplate.opsForZSet().add(CacheConsts.BOOK_VISIT_RANK_ZSET_KEY, tuples);
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            log.warn("等待实时点击榜冷启动预热锁被中断", ex);
        } finally {
            if (locked && lock.isLocked() && lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    /**
     * 将本批已落库书籍的最新总点击量同步写入实时榜 ZSet，让新晋热门书在刷盘周期内上榜。
     * 若 ZSet 尚未冷启动初始化，则跳过局部写入，避免后续查榜误跳过 Top N 全量预热。
     */
    private void syncBatchToRankZSet(List<BookVisitCountDeltaDto> batch) {
        if (!Boolean.TRUE.equals(stringRedisTemplate.hasKey(CacheConsts.BOOK_VISIT_RANK_ZSET_KEY))) {
            return;
        }
        List<Long> batchIds = batch.stream()
            .map(BookVisitCountDeltaDto::getBookId)
            .toList();
        List<BookInfo> updatedBooks = bookInfoMapper.selectBatchIds(batchIds);
        if (CollectionUtils.isEmpty(updatedBooks)) {
            return;
        }
        Set<ZSetOperations.TypedTuple<String>> tuples = new HashSet<>(updatedBooks.size());
        for (BookInfo book : updatedBooks) {
            if (book != null
                && book.getId() != null
                && book.getWordCount() != null
                && book.getWordCount() > 0
                && book.getVisitCount() != null) {
                tuples.add(new DefaultTypedTuple<>(
                    String.valueOf(book.getId()), book.getVisitCount().doubleValue()));
            }
        }
        if (!tuples.isEmpty()) {
            stringRedisTemplate.opsForZSet().add(CacheConsts.BOOK_VISIT_RANK_ZSET_KEY, tuples);
        }
    }

    /**
     * 解析 Hash 条目并按 bookId 升序排列，保证批量更新按固定主键顺序加锁，避免 InnoDB 死锁
     */
    private List<BookVisitCountDeltaDto> parseAndSortDeltas(Map<Object, Object> rawEntries) {
        if (CollectionUtils.isEmpty(rawEntries)) {
            return Collections.emptyList();
        }
        List<BookVisitCountDeltaDto> deltas = new ArrayList<>(rawEntries.size());
        for (Map.Entry<Object, Object> entry : rawEntries.entrySet()) {
            if (entry.getKey() == null || entry.getValue() == null) {
                continue;
            }
            try {
                long bookId = Long.parseLong(entry.getKey().toString());
                long delta = Long.parseLong(entry.getValue().toString());
                if (bookId > 0 && delta > 0) {
                    deltas.add(new BookVisitCountDeltaDto(bookId, delta));
                }
            } catch (NumberFormatException ex) {
                log.warn("忽略非法点击量增量条目: {}={}", entry.getKey(), entry.getValue());
            }
        }
        deltas.sort(Comparator.comparingLong(BookVisitCountDeltaDto::getBookId));
        return deltas;
    }

    /**
     * DB 批量更新异常时，将未落库的增量逐条通过 HINCRBY 累加归还主 Key，保证不与新请求覆盖冲突
     */
    private void restoreDeltasToMainKey(List<BookVisitCountDeltaDto> failedDeltas) {
        for (BookVisitCountDeltaDto item : failedDeltas) {
            try {
                stringRedisTemplate.opsForHash().increment(
                    CacheConsts.BOOK_VISIT_COUNT_DELTA_KEY,
                    String.valueOf(item.getBookId()),
                    item.getDelta()
                );
            } catch (DataAccessException ex) {
                log.error("归还点击量增量到 Redis 主 Hash 失败，bookId={}, delta={}",
                    item.getBookId(), item.getDelta(), ex);
            }
        }
    }

    private BookRankRespDto toBookRankRespDto(BookInfo book) {
        BookRankRespDto respDto = new BookRankRespDto();
        respDto.setId(book.getId());
        respDto.setCategoryId(book.getCategoryId());
        respDto.setCategoryName(book.getCategoryName());
        respDto.setBookName(book.getBookName());
        respDto.setAuthorName(book.getAuthorName());
        respDto.setPicUrl(book.getPicUrl());
        respDto.setBookDesc(book.getBookDesc());
        respDto.setLastChapterName(book.getLastChapterName());
        respDto.setLastChapterUpdateTime(book.getLastChapterUpdateTime());
        respDto.setWordCount(book.getWordCount());
        respDto.setVisitCount(book.getVisitCount());
        return respDto;
    }

}
