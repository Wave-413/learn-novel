package io.github.xxyopen.novel.manager.redis;

import io.github.xxyopen.novel.core.constant.CacheConsts;
import io.github.xxyopen.novel.dao.entity.UserReadHistory;
import io.github.xxyopen.novel.dao.mapper.UserBookshelfMapper;
import io.github.xxyopen.novel.dao.mapper.UserReadHistoryMapper;
import io.github.xxyopen.novel.dto.UserReadProgressDto;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;
import org.springframework.util.CollectionUtils;
import org.springframework.util.StringUtils;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * 用户阅读进度缓冲写合并与实时阅读记录 管理类
 *
 * @author xiongxiaoyang
 * @date 2026/12/03
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class UserReadHistoryManager {

    private static final int DEFAULT_BATCH_SIZE = 100;
    private static final int DEFAULT_CACHE_TTL_DAYS = 7;

    /**
     * 原子写入用户实时阅读进度 Hash 与全局脏写合并 Hash，并做时间戳防倒退校验
     */
    private static final DefaultRedisScript<Long> RECORD_PROGRESS_SCRIPT = new DefaultRedisScript<>(
        """
            local function extractTs(val)
                if not val then return -1 end
                local idx = string.find(val, ':')
                if not idx then return -1 end
                return tonumber(string.sub(val, idx + 1)) or -1
            end
            local newVal = ARGV[3] .. ':' .. ARGV[4]
            local newTs = tonumber(ARGV[4]) or 0
            local oldUserVal = redis.call('HGET', KEYS[1], ARGV[1])
            if newTs >= extractTs(oldUserVal) then
                redis.call('HSET', KEYS[1], ARGV[1], newVal)
            end
            redis.call('EXPIRE', KEYS[1], tonumber(ARGV[5]))
            local oldDirtyVal = redis.call('HGET', KEYS[2], ARGV[2])
            if newTs >= extractTs(oldDirtyVal) then
                redis.call('HSET', KEYS[2], ARGV[2], newVal)
            end
            return 1
            """,
        Long.class
    );

    /**
     * 若脏缓冲 Hash 存在，则原子重命名为临时快照 Key，避免刷盘期间并发写入丢失或重复刷盘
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

    /**
     * DB 刷盘失败归还脏记录时，仅在无更新时间戳覆盖时写回，避免旧进度覆盖新阅读记录
     */
    private static final DefaultRedisScript<Long> RESTORE_DIRTY_SCRIPT = new DefaultRedisScript<>(
        """
            local function extractTs(val)
                if not val then return -1 end
                local idx = string.find(val, ':')
                if not idx then return -1 end
                return tonumber(string.sub(val, idx + 1)) or -1
            end
            local oldDirtyVal = redis.call('HGET', KEYS[1], ARGV[1])
            local newTs = tonumber(ARGV[3]) or 0
            if newTs >= extractTs(oldDirtyVal) then
                redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
            end
            return 1
            """,
        Long.class
    );

    private final StringRedisTemplate stringRedisTemplate;

    private final UserReadHistoryMapper userReadHistoryMapper;

    private final UserBookshelfMapper userBookshelfMapper;

    @Value("${novel.read-history.batch-size:100}")
    private int batchSize = DEFAULT_BATCH_SIZE;

    @Value("${novel.read-history.cache-ttl-days:7}")
    private int cacheTtlDays = DEFAULT_CACHE_TTL_DAYS;

    /**
     * 记录或更新用户阅读进度（优先写合并至 Redis，Redis 异常时自动降级直写 MySQL）
     *
     * @param userId    用户ID
     * @param bookId    小说ID
     * @param chapterId 章节ID
     */
    public void recordReadProgress(Long userId, Long bookId, Long chapterId) {
        if (!isValidId(userId) || !isValidId(bookId) || !isValidId(chapterId)) {
            return;
        }
        long nowMillis = System.currentTimeMillis();
        long ttlSeconds = Math.max(1, cacheTtlDays) * 86400L;
        String userHashKey = buildUserHashKey(userId);
        String dirtyField = buildDirtyField(userId, bookId);
        try {
            stringRedisTemplate.execute(
                RECORD_PROGRESS_SCRIPT,
                List.of(userHashKey, CacheConsts.USER_READ_HISTORY_DIRTY_KEY),
                String.valueOf(bookId),
                dirtyField,
                String.valueOf(chapterId),
                String.valueOf(nowMillis),
                String.valueOf(ttlSeconds)
            );
        } catch (DataAccessException ex) {
            log.warn("Redis 记录阅读进度失败，降级直写 MySQL，userId={}, bookId={}, chapterId={}",
                userId, bookId, chapterId, ex);
            fallbackWriteToDb(userId, bookId, chapterId, nowMillis);
        }
    }

    /**
     * 获取用户全量实时阅读进度 Map（Key: bookId）
     */
    public Map<Long, UserReadProgressDto> getRealtimeProgressMap(Long userId) {
        if (!isValidId(userId)) {
            return Collections.emptyMap();
        }
        try {
            Map<Object, Object> rawEntries = stringRedisTemplate.opsForHash()
                .entries(buildUserHashKey(userId));
            if (CollectionUtils.isEmpty(rawEntries)) {
                return Collections.emptyMap();
            }
            Map<Long, UserReadProgressDto> result = new HashMap<>(rawEntries.size());
            for (Map.Entry<Object, Object> entry : rawEntries.entrySet()) {
                if (entry.getKey() == null || entry.getValue() == null) {
                    continue;
                }
                try {
                    long bookId = Long.parseLong(entry.getKey().toString());
                    UserReadProgressDto progress = parseProgressValue(
                        userId, bookId, entry.getValue().toString());
                    if (progress != null) {
                        result.put(bookId, progress);
                    }
                } catch (NumberFormatException ex) {
                    log.warn("忽略非法阅读进度缓存键，userId={}, key={}", userId, entry.getKey());
                }
            }
            return result;
        } catch (DataAccessException ex) {
            log.warn("读取 Redis 用户实时阅读进度失败，降级查 MySQL，userId={}", userId, ex);
            return Collections.emptyMap();
        }
    }

    /**
     * O(1) 读取用户单本书的实时阅读进度，未命中或异常返回 null
     */
    public UserReadProgressDto getRealtimeProgress(Long userId, Long bookId) {
        if (!isValidId(userId) || !isValidId(bookId)) {
            return null;
        }
        try {
            Object raw = stringRedisTemplate.opsForHash()
                .get(buildUserHashKey(userId), String.valueOf(bookId));
            if (raw == null) {
                return null;
            }
            return parseProgressValue(userId, bookId, raw.toString());
        } catch (DataAccessException ex) {
            log.warn("读取 Redis 单书实时阅读进度失败，userId={}, bookId={}", userId, bookId, ex);
            return null;
        }
    }

    /**
     * 删除阅读历史时同步清理实时 Hash 与脏写缓冲，防止已被删除的记录在定时刷盘时“复活”
     */
    public void removeProgress(Long userId, Long bookId) {
        if (!isValidId(userId) || !isValidId(bookId)) {
            return;
        }
        try {
            HashOperations<String, Object, Object> hashOps = stringRedisTemplate.opsForHash();
            hashOps.delete(buildUserHashKey(userId), String.valueOf(bookId));
            hashOps.delete(CacheConsts.USER_READ_HISTORY_DIRTY_KEY, buildDirtyField(userId, bookId));
        } catch (DataAccessException ex) {
            log.warn("清理 Redis 阅读进度缓存失败，userId={}, bookId={}", userId, bookId, ex);
        }
    }

    /**
     * 原子切换脏写快照并批量刷盘至 user_read_history 与已入书架的 user_bookshelf
     *
     * @return 成功刷盘的记录数
     */
    public int flushReadHistoryToDb() {
        String flushingKey = CacheConsts.USER_READ_HISTORY_FLUSHING_KEY_PREFIX + UUID.randomUUID();
        Long renamed = stringRedisTemplate.execute(
            RENAME_IF_EXISTS_SCRIPT,
            List.of(CacheConsts.USER_READ_HISTORY_DIRTY_KEY, flushingKey)
        );
        if (!Objects.equals(renamed, 1L)) {
            return 0;
        }

        int flushedCount = 0;
        try {
            Map<Object, Object> rawEntries = stringRedisTemplate.opsForHash().entries(flushingKey);
            List<UserReadProgressDto> records = parseAndSortDirtyEntries(rawEntries);
            if (records.isEmpty()) {
                return 0;
            }

            int effectiveBatchSize = batchSize > 0 ? batchSize : DEFAULT_BATCH_SIZE;
            for (int start = 0; start < records.size(); start += effectiveBatchSize) {
                int end = Math.min(start + effectiveBatchSize, records.size());
                List<UserReadProgressDto> batch = records.subList(start, end);
                List<UserReadHistory> entityBatch = batch.stream().map(this::toEntity).toList();
                try {
                    userReadHistoryMapper.batchUpsert(entityBatch);
                    userBookshelfMapper.batchSyncPreContentId(entityBatch);
                    flushedCount += entityBatch.size();
                } catch (Exception ex) {
                    log.error("批量刷盘阅读进度到 MySQL 失败，准备归还剩余脏记录，起始下标={}", start, ex);
                    restoreDirtyRecords(records.subList(start, records.size()));
                    break;
                }
            }
            return flushedCount;
        } finally {
            try {
                stringRedisTemplate.delete(flushingKey);
            } catch (DataAccessException ex) {
                log.error("清理阅读进度临时快照 Key 失败，flushingKey={}", flushingKey, ex);
            }
        }
    }

    private void fallbackWriteToDb(Long userId, Long bookId, Long chapterId, long nowMillis) {
        try {
            UserReadHistory entity = toEntity(new UserReadProgressDto(userId, bookId, chapterId, nowMillis));
            List<UserReadHistory> singleList = List.of(entity);
            userReadHistoryMapper.batchUpsert(singleList);
            userBookshelfMapper.batchSyncPreContentId(singleList);
        } catch (Exception dbEx) {
            log.warn("降级直写 MySQL 阅读进度失败（已忽略，不影响阅读主流程），userId={}, bookId={}",
                userId, bookId, dbEx);
        }
    }

    private List<UserReadProgressDto> parseAndSortDirtyEntries(Map<Object, Object> rawEntries) {
        if (CollectionUtils.isEmpty(rawEntries)) {
            return Collections.emptyList();
        }
        List<UserReadProgressDto> records = new ArrayList<>(rawEntries.size());
        for (Map.Entry<Object, Object> entry : rawEntries.entrySet()) {
            if (entry.getKey() == null || entry.getValue() == null) {
                continue;
            }
            String field = entry.getKey().toString();
            int splitIdx = field.indexOf(':');
            if (splitIdx <= 0 || splitIdx >= field.length() - 1) {
                continue;
            }
            try {
                long userId = Long.parseLong(field.substring(0, splitIdx));
                long bookId = Long.parseLong(field.substring(splitIdx + 1));
                UserReadProgressDto dto = parseProgressValue(userId, bookId, entry.getValue().toString());
                if (dto != null) {
                    records.add(dto);
                }
            } catch (NumberFormatException ex) {
                log.warn("忽略非法阅读进度脏缓冲条目: {}={}", entry.getKey(), entry.getValue());
            }
        }
        // 按 (userId, bookId) 固定顺序加锁，避免并发批处理触发 InnoDB 死锁
        records.sort(Comparator.comparingLong(UserReadProgressDto::getUserId)
            .thenComparingLong(UserReadProgressDto::getBookId));
        return records;
    }

    private void restoreDirtyRecords(List<UserReadProgressDto> remaining) {
        for (UserReadProgressDto item : remaining) {
            try {
                stringRedisTemplate.execute(
                    RESTORE_DIRTY_SCRIPT,
                    List.of(CacheConsts.USER_READ_HISTORY_DIRTY_KEY),
                    buildDirtyField(item.getUserId(), item.getBookId()),
                    item.getPreContentId() + ":" + item.getUpdateTimeMillis(),
                    String.valueOf(item.getUpdateTimeMillis())
                );
            } catch (DataAccessException ex) {
                log.error("归还阅读进度脏记录到 Redis 失败，userId={}, bookId={}",
                    item.getUserId(), item.getBookId(), ex);
            }
        }
    }

    private UserReadProgressDto parseProgressValue(Long userId, Long bookId, String rawValue) {
        if (!StringUtils.hasText(rawValue)) {
            return null;
        }
        int splitIdx = rawValue.indexOf(':');
        if (splitIdx <= 0 || splitIdx >= rawValue.length() - 1) {
            return null;
        }
        try {
            long chapterId = Long.parseLong(rawValue.substring(0, splitIdx));
            long updateTimeMillis = Long.parseLong(rawValue.substring(splitIdx + 1));
            if (chapterId <= 0 || updateTimeMillis <= 0) {
                return null;
            }
            return new UserReadProgressDto(userId, bookId, chapterId, updateTimeMillis);
        } catch (NumberFormatException ex) {
            return null;
        }
    }

    private UserReadHistory toEntity(UserReadProgressDto dto) {
        LocalDateTime time = LocalDateTime.ofInstant(
            Instant.ofEpochMilli(dto.getUpdateTimeMillis()), ZoneId.systemDefault());
        UserReadHistory entity = new UserReadHistory();
        entity.setUserId(dto.getUserId());
        entity.setBookId(dto.getBookId());
        entity.setPreContentId(dto.getPreContentId());
        entity.setCreateTime(time);
        entity.setUpdateTime(time);
        return entity;
    }

    private String buildUserHashKey(Long userId) {
        return CacheConsts.USER_READ_HISTORY_HASH_KEY_PREFIX + userId;
    }

    private String buildDirtyField(Long userId, Long bookId) {
        return userId + ":" + bookId;
    }

    private boolean isValidId(Long id) {
        return id != null && id > 0;
    }

}
