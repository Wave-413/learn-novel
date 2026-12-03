package io.github.xxyopen.novel.core.constant;

/**
 * 缓存相关常量
 *
 * @author xiongxiaoyang
 * @date 2022/5/12
 */
public class CacheConsts {

    /**
     * 本项目 Redis 缓存前缀
     */
    public static final String REDIS_CACHE_PREFIX = "Cache::Novel::";


    /**
     * Caffeine 缓存管理器
     */
    public static final String CAFFEINE_CACHE_MANAGER = "caffeineCacheManager";

    /**
     * Redis 缓存管理器
     */
    public static final String REDIS_CACHE_MANAGER = "redisCacheManager";

    /**
     * 首页小说推荐缓存
     */
    public static final String HOME_BOOK_CACHE_NAME = "homeBookCache";

    /**
     * 最新新闻缓存
     */
    public static final String LATEST_NEWS_CACHE_NAME = "latestNewsCache";

    /**
     * 小说点击榜缓存
     */
    public static final String BOOK_VISIT_RANK_CACHE_NAME = "bookVisitRankCache";

    /**
     * 小说新书榜缓存
     */
    public static final String BOOK_NEWEST_RANK_CACHE_NAME = "bookNewestRankCache";

    /**
     * 小说更新榜缓存
     */
    public static final String BOOK_UPDATE_RANK_CACHE_NAME = "bookUpdateRankCache";

    /**
     * 首页友情链接缓存
     */
    public static final String HOME_FRIEND_LINK_CACHE_NAME = "homeFriendLinkCache";

    /**
     * 小说分类列表缓存
     */
    public static final String BOOK_CATEGORY_LIST_CACHE_NAME = "bookCategoryListCache";

    /**
     * 小说信息缓存
     */
    public static final String BOOK_INFO_CACHE_NAME = "bookInfoCache";

    /**
     * 小说章节缓存
     */
    public static final String BOOK_CHAPTER_CACHE_NAME = "bookChapterCache";

    /**
     * 小说内容缓存
     */
    public static final String BOOK_CONTENT_CACHE_NAME = "bookContentCache";

    /**
     * 最近更新小说ID列表缓存
     */
    public static final String LAST_UPDATE_BOOK_ID_LIST_CACHE_NAME = "lastUpdateBookIdListCache";

    /**
     * 图片验证码缓存 KEY
     */
    public static final String IMG_VERIFY_CODE_CACHE_KEY =
        REDIS_CACHE_PREFIX + "imgVerifyCodeCache::";

    /**
     * 用户信息缓存
     */
    public static final String USER_INFO_CACHE_NAME = "userInfoCache";

    /**
     * 作家信息缓存
     */
    public static final String AUTHOR_INFO_CACHE_NAME = "authorInfoCache";

    /**
     * 小说点击量增量缓冲 Hash KEY（Field: bookId, Value: delta）
     */
    public static final String BOOK_VISIT_COUNT_DELTA_KEY =
        REDIS_CACHE_PREFIX + "bookVisitCountDelta";

    /**
     * 小说点击量刷盘临时快照 Hash KEY 前缀
     */
    public static final String BOOK_VISIT_COUNT_FLUSHING_KEY_PREFIX =
        REDIS_CACHE_PREFIX + "bookVisitCountDelta::flushing::";

    /**
     * 小说实时点击榜 ZSet KEY（Member: bookId, Score: visitCount）
     */
    public static final String BOOK_VISIT_RANK_ZSET_KEY =
        REDIS_CACHE_PREFIX + "bookVisitRankZSet";

    /**
     * 小说实时点击榜冷启动预热分布式锁 KEY
     */
    public static final String BOOK_VISIT_RANK_INIT_LOCK_KEY =
        "Lock::bookVisitRankInit";

    /**
     * 小说信息二级缓存 Redis Key 前缀
     */
    public static final String BOOK_INFO_REDIS_KEY_PREFIX =
        REDIS_CACHE_PREFIX + BOOK_INFO_CACHE_NAME + "::";

    /**
     * 小说信息本地缓存失效广播频道（Redis Pub/Sub Topic）
     */
    public static final String BOOK_INFO_CACHE_EVICT_TOPIC =
        REDIS_CACHE_PREFIX + "bookInfoCacheEvict";

    /**
     * 小说信息回源互斥分布式锁前缀
     */
    public static final String BOOK_INFO_LOAD_LOCK_PREFIX =
        "Lock::bookInfoLoad::";

    /**
     * 缓存穿透空占位值
     */
    public static final String CACHE_NULL_VALUE = "NULL";

    /**
     * MQ 生产者投递失败补偿池 Hash KEY（Field: messageId, Value: FailedPublishRecord JSON）
     */
    public static final String MQ_PUBLISH_FAIL_POOL_KEY =
        REDIS_CACHE_PREFIX + "mq:publishFailPool";

    /**
     * MQ 生产者投递失败重试调度 ZSet KEY（Member: messageId, Score: nextRetryTimeMillis）
     */
    public static final String MQ_PUBLISH_FAIL_RETRY_ZSET_KEY =
        REDIS_CACHE_PREFIX + "mq:publishFailRetryZSet";

    /**
     * MQ 生产者投递超限死信告警池 Hash KEY（Field: messageId, Value: FailedPublishRecord JSON）
     */
    public static final String MQ_PUBLISH_DEAD_POOL_KEY =
        REDIS_CACHE_PREFIX + "mq:publishDeadPool";

    /**
     * ES 同步消费幂等记录 Key 前缀（Value: PROCESSING / DONE）
     */
    public static final String MQ_BOOK_ES_CONSUMED_KEY_PREFIX =
        REDIS_CACHE_PREFIX + "mq:es:consumed:";

    /**
     * ES 同步书籍最新事件版本号（eventTimestamp）Key 前缀，防止乱序覆盖
     */
    public static final String MQ_BOOK_ES_VERSION_KEY_PREFIX =
        REDIS_CACHE_PREFIX + "mq:es:version:";

    /**
     * 作家 AI 助手滑动窗口限流 ZSet Key 前缀
     */
    public static final String AI_RATE_LIMIT_KEY_PREFIX =
        REDIS_CACHE_PREFIX + "ai:rateLimit:";

    /**
     * 作家 AI 助手每日调用额度 Key 前缀
     */
    public static final String AI_DAILY_QUOTA_KEY_PREFIX =
        REDIS_CACHE_PREFIX + "ai:dailyQuota:";

    /**
     * 用户实时阅读进度 Hash KEY 前缀（Field: bookId, Value: chapterId:epochMillis）
     */
    public static final String USER_READ_HISTORY_HASH_KEY_PREFIX =
        REDIS_CACHE_PREFIX + "user:readHistory:";

    /**
     * 用户阅读进度待刷盘脏写合并 Hash KEY（Field: userId:bookId, Value: chapterId:epochMillis）
     */
    public static final String USER_READ_HISTORY_DIRTY_KEY =
        REDIS_CACHE_PREFIX + "user:readHistory:dirty";

    /**
     * 用户阅读进度刷盘临时快照 Hash KEY 前缀
     */
    public static final String USER_READ_HISTORY_FLUSHING_KEY_PREFIX =
        REDIS_CACHE_PREFIX + "user:readHistory:flushing::";

    /**
     * 缓存配置常量
     */
    public enum CacheEnum {

        HOME_BOOK_CACHE(0, HOME_BOOK_CACHE_NAME, 60 * 60 * 24, 1),

        LATEST_NEWS_CACHE(0, LATEST_NEWS_CACHE_NAME, 60 * 10, 1),

        BOOK_VISIT_RANK_CACHE(2, BOOK_VISIT_RANK_CACHE_NAME, 60 * 60 * 6, 1),

        BOOK_NEWEST_RANK_CACHE(0, BOOK_NEWEST_RANK_CACHE_NAME, 60 * 30, 1),

        BOOK_UPDATE_RANK_CACHE(0, BOOK_UPDATE_RANK_CACHE_NAME, 60, 1),

        HOME_FRIEND_LINK_CACHE(2, HOME_FRIEND_LINK_CACHE_NAME, 0, 1),

        BOOK_CATEGORY_LIST_CACHE(0, BOOK_CATEGORY_LIST_CACHE_NAME, 0, 2),

        BOOK_INFO_CACHE(0, BOOK_INFO_CACHE_NAME, 60 * 60 * 18, 500),

        BOOK_CHAPTER_CACHE(0, BOOK_CHAPTER_CACHE_NAME, 60 * 60 * 6, 5000),

        BOOK_CONTENT_CACHE(2, BOOK_CONTENT_CACHE_NAME, 60 * 60 * 12, 3000),

        LAST_UPDATE_BOOK_ID_LIST_CACHE(0, LAST_UPDATE_BOOK_ID_LIST_CACHE_NAME, 60 * 60, 10),

        USER_INFO_CACHE(2, USER_INFO_CACHE_NAME, 60 * 60 * 24, 10000),

        AUTHOR_INFO_CACHE(2, AUTHOR_INFO_CACHE_NAME, 60 * 60 * 48, 1000);

        /**
         * 缓存类型 0-本地 1-本地和远程 2-远程
         */
        private int type;
        /**
         * 缓存的名字
         */
        private String name;
        /**
         * 失效时间（秒） 0-永不失效
         */
        private int ttl;
        /**
         * 最大容量
         */
        private int maxSize;

        CacheEnum(int type, String name, int ttl, int maxSize) {
            this.type = type;
            this.name = name;
            this.ttl = ttl;
            this.maxSize = maxSize;
        }

        public boolean isLocal() {
            return type <= 1;
        }

        public boolean isRemote() {
            return type >= 1;
        }

        public String getName() {
            return name;
        }

        public int getTtl() {
            return ttl;
        }

        public int getMaxSize() {
            return maxSize;
        }

    }

}
