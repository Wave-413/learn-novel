package io.github.xxyopen.novel.core.listener;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.Result;
import co.elastic.clients.elasticsearch.core.DeleteRequest;
import co.elastic.clients.elasticsearch.core.DeleteResponse;
import co.elastic.clients.elasticsearch.core.IndexRequest;
import co.elastic.clients.elasticsearch.core.IndexResponse;
import com.rabbitmq.client.Channel;
import io.github.xxyopen.novel.core.constant.AmqpConsts;
import io.github.xxyopen.novel.core.constant.CacheConsts;
import io.github.xxyopen.novel.core.constant.EsConsts;
import io.github.xxyopen.novel.dao.entity.BookInfo;
import io.github.xxyopen.novel.dao.mapper.BookInfoMapper;
import io.github.xxyopen.novel.dto.es.EsBookDto;
import io.github.xxyopen.novel.dto.mq.BookChangeMsgDto;
import io.github.xxyopen.novel.manager.mq.BookEsSyncIdempotencyManager;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.data.redis.core.script.RedisScript;

import java.io.IOException;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * {@link RabbitQueueListener} 与 {@link BookEsSyncIdempotencyManager} 单元测试
 *
 * @author xiongxiaoyang
 * @date 2026/12/02
 */
@ExtendWith(MockitoExtension.class)
class RabbitQueueListenerTest {

    @Mock
    private BookInfoMapper bookInfoMapper;

    @Mock
    private ElasticsearchClient esClient;

    @Mock
    private StringRedisTemplate stringRedisTemplate;

    @Mock
    private ValueOperations<String, String> valueOperations;

    @Mock
    private Channel channel;

    private BookEsSyncIdempotencyManager idempotencyManager;

    private RabbitQueueListener listener;

    @BeforeEach
    void setUp() {
        lenient().when(stringRedisTemplate.opsForValue()).thenReturn(valueOperations);
        idempotencyManager = new BookEsSyncIdempotencyManager(stringRedisTemplate);
        listener = new RabbitQueueListener(bookInfoMapper, esClient, idempotencyManager);
        listener.setMaxRetryAttempts(3);
        listener.setRetryBackoffMs(0L);
    }

    /**
     * 1. 正常消费：校验通过 -> 查 MySQL -> 写 ES -> 标记 DONE & 推进版本 -> 手动 ACK
     */
    @Test
    @SuppressWarnings("unchecked")
    void updateEsBookShouldSyncToEsAndAckOnSuccess() throws Exception {
        BookChangeMsgDto msg = buildMsg("msg-1", 10L, 2000L);
        Message raw = buildRawMessage(1L);
        BookInfo book = buildBookInfo(10L, LocalDateTime.now());
        IndexResponse indexResponse = buildIndexResponse(1L);

        when(valueOperations.setIfAbsent(
            eq(CacheConsts.MQ_BOOK_ES_CONSUMED_KEY_PREFIX + "msg-1"),
            eq("PROCESSING"), any(Duration.class))).thenReturn(true);
        when(valueOperations.get(CacheConsts.MQ_BOOK_ES_VERSION_KEY_PREFIX + 10L)).thenReturn("1000");
        when(bookInfoMapper.selectById(10L)).thenReturn(book);
        when(esClient.index(any(IndexRequest.class))).thenReturn(indexResponse);

        listener.updateEsBook(msg, raw, channel);

        verify(esClient, times(1)).index(any(IndexRequest.class));
        verify(valueOperations).set(
            eq(CacheConsts.MQ_BOOK_ES_CONSUMED_KEY_PREFIX + "msg-1"),
            eq("DONE"), any(Duration.class));
        verify(stringRedisTemplate).execute(
            any(RedisScript.class), eq(List.of(CacheConsts.MQ_BOOK_ES_VERSION_KEY_PREFIX + 10L)),
            eq("2000"), anyString());
        verify(channel).basicAck(1L, false);
        verify(channel, never()).basicNack(eq(1L), eq(false), eq(false));
    }

    /**
     * 2. 消费幂等：相同 messageId 已消费完成，直接 ACK，不重复查询 DB 或写 ES
     */
    @Test
    void updateEsBookShouldAckAndSkipWhenAlreadyConsumed() throws Exception {
        BookChangeMsgDto msg = buildMsg("msg-dup", 10L, 2000L);
        Message raw = buildRawMessage(2L);

        when(valueOperations.setIfAbsent(
            eq(CacheConsts.MQ_BOOK_ES_CONSUMED_KEY_PREFIX + "msg-dup"),
            eq("PROCESSING"), any(Duration.class))).thenReturn(false);
        when(valueOperations.get(CacheConsts.MQ_BOOK_ES_CONSUMED_KEY_PREFIX + "msg-dup"))
            .thenReturn("DONE");

        listener.updateEsBook(msg, raw, channel);

        verify(channel).basicAck(2L, false);
        verifyNoInteractions(bookInfoMapper, esClient);
    }

    /**
     * 3. 乱序防覆盖：旧版本消息到达时释放占位、跳过 ES 写入并直接 ACK
     */
    @Test
    @SuppressWarnings("unchecked")
    void updateEsBookShouldDiscardStaleVersionMessageAndAck() throws Exception {
        BookChangeMsgDto staleMsg = buildMsg("msg-old", 10L, 1000L);
        Message raw = buildRawMessage(3L);

        when(valueOperations.setIfAbsent(
            eq(CacheConsts.MQ_BOOK_ES_CONSUMED_KEY_PREFIX + "msg-old"),
            eq("PROCESSING"), any(Duration.class))).thenReturn(true);
        when(valueOperations.get(CacheConsts.MQ_BOOK_ES_VERSION_KEY_PREFIX + 10L)).thenReturn("5000");

        listener.updateEsBook(staleMsg, raw, channel);

        verify(stringRedisTemplate).execute(
            any(RedisScript.class),
            eq(List.of(CacheConsts.MQ_BOOK_ES_CONSUMED_KEY_PREFIX + "msg-old")),
            eq("PROCESSING"));
        verify(channel).basicAck(3L, false);
        verifyNoInteractions(bookInfoMapper, esClient);
    }

    /**
     * 4. 书籍已不存在时清理 ES 文档并 ACK，避免 NPE 死循环
     */
    @Test
    void updateEsBookShouldDeleteEsDocWhenBookMissingInDb() throws Exception {
        BookChangeMsgDto msg = buildMsg("msg-del", 99L, 3000L);
        Message raw = buildRawMessage(4L);
        DeleteResponse deleteResponse = buildDeleteResponse(Result.Deleted);

        when(valueOperations.setIfAbsent(anyString(), eq("PROCESSING"), any(Duration.class))).thenReturn(true);
        when(valueOperations.get(CacheConsts.MQ_BOOK_ES_VERSION_KEY_PREFIX + 99L)).thenReturn(null);
        when(bookInfoMapper.selectById(99L)).thenReturn(null);
        when(esClient.delete(any(DeleteRequest.class))).thenReturn(deleteResponse);

        listener.updateEsBook(msg, raw, channel);

        verify(esClient).delete(any(DeleteRequest.class));
        verify(channel).basicAck(4L, false);
    }

    /**
     * 5. 新建作品尚未发布章节（lastChapterUpdateTime 为 null）同步 ES 不抛 NPE
     */
    @Test
    @SuppressWarnings("unchecked")
    void updateEsBookShouldHandleNullLastChapterUpdateTimeWithoutNpe() throws Exception {
        BookChangeMsgDto msg = buildMsg("msg-null-time", 12L, 3000L);
        Message raw = buildRawMessage(5L);
        BookInfo book = buildBookInfo(12L, null);
        IndexResponse indexResponse = buildIndexResponse(1L);

        when(valueOperations.setIfAbsent(anyString(), eq("PROCESSING"), any(Duration.class))).thenReturn(true);
        when(bookInfoMapper.selectById(12L)).thenReturn(book);
        when(esClient.index(any(IndexRequest.class))).thenReturn(indexResponse);

        listener.updateEsBook(msg, raw, channel);

        ArgumentCaptor<IndexRequest<EsBookDto>> requestCaptor = ArgumentCaptor.forClass(IndexRequest.class);
        verify(esClient).index(requestCaptor.capture());
        assertThat(requestCaptor.getValue().document()).isNotNull();
        assertThat(requestCaptor.getValue().document().getLastChapterUpdateTime()).isNull();
        verify(channel).basicAck(5L, false);
    }

    /**
     * 6. ES 瞬时抖动前 2 次失败、第 3 次成功：完成同步并 ACK
     */
    @Test
    @SuppressWarnings("unchecked")
    void updateEsBookShouldSucceedAfterTransientFailuresWithinRetryLimit() throws Exception {
        BookChangeMsgDto msg = buildMsg("msg-flaky", 15L, 4000L);
        Message raw = buildRawMessage(6L);
        BookInfo book = buildBookInfo(15L, LocalDateTime.now());
        IndexResponse indexResponse = buildIndexResponse(2L);

        when(valueOperations.setIfAbsent(anyString(), eq("PROCESSING"), any(Duration.class))).thenReturn(true);
        when(bookInfoMapper.selectById(15L)).thenReturn(book);
        when(esClient.index(any(IndexRequest.class)))
            .thenThrow(new IOException("ES timeout 1"))
            .thenThrow(new IOException("ES timeout 2"))
            .thenReturn(indexResponse);

        listener.updateEsBook(msg, raw, channel);

        verify(esClient, times(3)).index(any(IndexRequest.class));
        verify(channel).basicAck(6L, false);
        verify(channel, never()).basicNack(eq(6L), eq(false), eq(false));
    }

    /**
     * 7. 重试耗尽仍失败（如 ES 停机）：释放 PROCESSING 占位并 basicNack(requeue=false) 转入 DLQ
     */
    @Test
    @SuppressWarnings("unchecked")
    void updateEsBookShouldReleaseProcessingAndNackToDlqWhenRetriesExhausted() throws Exception {
        BookChangeMsgDto msg = buildMsg("msg-down", 16L, 5000L);
        Message raw = buildRawMessage(7L);
        BookInfo book = buildBookInfo(16L, LocalDateTime.now());

        when(valueOperations.setIfAbsent(anyString(), eq("PROCESSING"), any(Duration.class))).thenReturn(true);
        when(bookInfoMapper.selectById(16L)).thenReturn(book);
        when(esClient.index(any(IndexRequest.class))).thenThrow(new IOException("ES connection refused"));

        listener.updateEsBook(msg, raw, channel);

        verify(esClient, times(3)).index(any(IndexRequest.class));
        verify(stringRedisTemplate).execute(
            any(RedisScript.class),
            eq(List.of(CacheConsts.MQ_BOOK_ES_CONSUMED_KEY_PREFIX + "msg-down")),
            eq("PROCESSING"));
        verify(channel).basicNack(7L, false, false);
        verify(channel, never()).basicAck(7L, false);
    }

    /**
     * 8. 非法毒消息（缺少 bookId 或 messageId）：直接 basicNack(requeue=false) 转入 DLQ
     */
    @Test
    void updateEsBookShouldNackMalformedMessageImmediately() throws Exception {
        BookChangeMsgDto invalidMsg = BookChangeMsgDto.builder().messageId("").bookId(null).build();
        Message raw = buildRawMessage(8L);

        listener.updateEsBook(invalidMsg, raw, channel);

        verify(channel).basicNack(8L, false, false);
        verifyNoInteractions(bookInfoMapper, esClient);
    }

    /**
     * 9. Redis 异常时幂等管理器优雅降级放行，确保 ES 同步链路不中断
     */
    @Test
    @SuppressWarnings("unchecked")
    void updateEsBookShouldFallbackAndSyncWhenRedisUnavailable() throws Exception {
        BookChangeMsgDto msg = buildMsg("msg-redis-down", 18L, 6000L);
        Message raw = buildRawMessage(9L);
        BookInfo book = buildBookInfo(18L, LocalDateTime.now());
        IndexResponse indexResponse = buildIndexResponse(1L);

        when(valueOperations.setIfAbsent(anyString(), eq("PROCESSING"), any(Duration.class)))
            .thenThrow(new RedisConnectionFailureException("Redis down"));
        when(bookInfoMapper.selectById(18L)).thenReturn(book);
        when(esClient.index(any(IndexRequest.class))).thenReturn(indexResponse);

        listener.updateEsBook(msg, raw, channel);

        verify(esClient).index(any(IndexRequest.class));
        verify(channel).basicAck(9L, false);
    }

    private BookChangeMsgDto buildMsg(String messageId, Long bookId, Long eventTimestamp) {
        return BookChangeMsgDto.builder()
            .messageId(messageId)
            .bookId(bookId)
            .eventTimestamp(eventTimestamp)
            .eventType(AmqpConsts.BookChangeMq.EVENT_CHAPTER_UPDATE)
            .build();
    }

    private Message buildRawMessage(long deliveryTag) {
        MessageProperties props = new MessageProperties();
        props.setDeliveryTag(deliveryTag);
        return new Message(new byte[0], props);
    }

    private BookInfo buildBookInfo(Long bookId, LocalDateTime lastChapterUpdateTime) {
        BookInfo book = new BookInfo();
        book.setId(bookId);
        book.setBookName("测试小说");
        book.setAuthorId(1L);
        book.setAuthorName("测试作家");
        book.setCategoryId(1L);
        book.setCategoryName("玄幻奇幻");
        book.setBookDesc("简介");
        book.setScore(8);
        book.setBookStatus(0);
        book.setVisitCount(100L);
        book.setWordCount(5000);
        book.setCommentCount(10);
        book.setWorkDirection(0);
        book.setIsVip(0);
        book.setLastChapterId(1001L);
        book.setLastChapterName("第1章");
        book.setLastChapterUpdateTime(lastChapterUpdateTime);
        return book;
    }

    private IndexResponse buildIndexResponse(long version) {
        return IndexResponse.of(b -> b
            .index(EsConsts.BookIndex.INDEX_NAME)
            .id("1")
            .result(Result.Updated)
            .version(version)
            .seqNo(0L)
            .primaryTerm(1L)
            .shards(s -> s.total(1).successful(1).failed(0)));
    }

    private DeleteResponse buildDeleteResponse(Result result) {
        return DeleteResponse.of(b -> b
            .index(EsConsts.BookIndex.INDEX_NAME)
            .id("99")
            .result(result)
            .version(1L)
            .seqNo(0L)
            .primaryTerm(1L)
            .shards(s -> s.total(1).successful(1).failed(0)));
    }

}
