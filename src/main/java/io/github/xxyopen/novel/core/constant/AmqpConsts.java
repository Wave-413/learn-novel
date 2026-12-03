package io.github.xxyopen.novel.core.constant;

/**
 * AMQP 相关常量
 *
 * @author xiongxiaoyang
 * @date 2022/5/25
 */
public class AmqpConsts {

    /**
     * 小说信息改变 MQ
     */
    public static class BookChangeMq {

        /**
         * 小说信息改变交换机
         */
        public static final String EXCHANGE_NAME = "EXCHANGE-BOOK-CHANGE";

        /**
         * Elasticsearch book 索引更新的队列
         */
        public static final String QUEUE_ES_UPDATE = "QUEUE-ES-BOOK-UPDATE";

        /**
         * Redis book 缓存更新的队列
         */
        public static final String QUEUE_REDIS_UPDATE = "QUEUE-REDIS-BOOK-UPDATE";

        /**
         * 小说信息改变死信交换机（DLX）
         */
        public static final String DLX_EXCHANGE_NAME = "EXCHANGE-BOOK-CHANGE-DLX";

        /**
         * Elasticsearch book 索引更新死信队列（DLQ）
         */
        public static final String DLQ_ES_UPDATE = "QUEUE-ES-BOOK-UPDATE-DLQ";

        /**
         * Elasticsearch book 索引更新死信路由键
         */
        public static final String DLQ_ES_UPDATE_ROUTING_KEY = "book.es.update.dlq";

        /**
         * 通用书籍变更事件类型
         */
        public static final String EVENT_BOOK_CHANGE = "BOOK_CHANGE";

        /**
         * 新增章节事件类型
         */
        public static final String EVENT_CHAPTER_SAVE = "CHAPTER_SAVE";

        /**
         * 更新章节事件类型
         */
        public static final String EVENT_CHAPTER_UPDATE = "CHAPTER_UPDATE";

        /**
         * 删除章节事件类型
         */
        public static final String EVENT_CHAPTER_DELETE = "CHAPTER_DELETE";

        /**
         * 死信队列补偿重放事件类型
         */
        public static final String EVENT_DLQ_REPLAY = "DLQ_REPLAY";

    }

}
