package io.github.xxyopen.novel.manager.mq;

import io.github.xxyopen.novel.core.constant.AmqpConsts;
import io.github.xxyopen.novel.core.constant.CacheConsts;
import io.github.xxyopen.novel.dto.mq.BookChangeMsgDto;
import io.github.xxyopen.novel.manager.mq.MqReliableCompensateManager.FailedPublishRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessagePostProcessor;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Duration;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * {@link AmqpMsgManager} 与 {@link MqReliableCompensateManager} 单元测试
 *
 * @author xiongxiaoyang
 * @date 2026/12/02
 */
@ExtendWith(MockitoExtension.class)
class AmqpMsgManagerTest {

    @Mock
    private RabbitTemplate rabbitTemplate;

    @Mock
    private StringRedisTemplate stringRedisTemplate;

    @Mock
    private HashOperations<String, Object, Object> hashOperations;

    @Mock
    private ZSetOperations<String, String> zSetOperations;

    private MqReliableCompensateManager compensateManager;

    private AmqpMsgManager amqpMsgManager;

    @BeforeEach
    void setUp() {
        lenient().when(stringRedisTemplate.opsForHash()).thenReturn(hashOperations);
        lenient().when(stringRedisTemplate.opsForZSet()).thenReturn(zSetOperations);
        compensateManager = new MqReliableCompensateManager(stringRedisTemplate);
        compensateManager.setMaxRetry(3);
        amqpMsgManager = new AmqpMsgManager(rabbitTemplate, compensateManager);
        amqpMsgManager.setAmqpEnabled(true);
    }

    /**
     * 1. 非事务环境直接发送：消息包含 UUID、单调递增版本号、持久化投递模式与关联对象
     */
    @Test
    void sendBookChangeMsgOutsideTransactionShouldSendPersistentMessageWithMonotonicTimestamp() {
        amqpMsgManager.sendBookChangeMsg(101L, AmqpConsts.BookChangeMq.EVENT_CHAPTER_SAVE);
        amqpMsgManager.sendBookChangeMsg(101L, AmqpConsts.BookChangeMq.EVENT_CHAPTER_UPDATE);

        ArgumentCaptor<BookChangeMsgDto> msgCaptor = ArgumentCaptor.forClass(BookChangeMsgDto.class);
        ArgumentCaptor<MessagePostProcessor> processorCaptor = ArgumentCaptor.forClass(MessagePostProcessor.class);
        ArgumentCaptor<CorrelationData> corrCaptor = ArgumentCaptor.forClass(CorrelationData.class);

        verify(rabbitTemplate, times(2)).convertAndSend(
            eq(AmqpConsts.BookChangeMq.EXCHANGE_NAME),
            eq(""),
            msgCaptor.capture(),
            processorCaptor.capture(),
            corrCaptor.capture());

        List<BookChangeMsgDto> sentMsgs = msgCaptor.getAllValues();
        assertThat(sentMsgs).hasSize(2);
        assertThat(sentMsgs.get(0).getMessageId()).isNotBlank();
        assertThat(sentMsgs.get(1).getMessageId()).isNotEqualTo(sentMsgs.get(0).getMessageId());
        assertThat(sentMsgs.get(1).getEventTimestamp()).isGreaterThan(sentMsgs.get(0).getEventTimestamp());
        assertThat(sentMsgs.get(0).getEventType()).isEqualTo(AmqpConsts.BookChangeMq.EVENT_CHAPTER_SAVE);

        // 验证 MessagePostProcessor 设置了持久化与 messageId
        MessageProperties props = new MessageProperties();
        Message processed = processorCaptor.getAllValues().get(0)
            .postProcessMessage(new Message(new byte[0], props));
        assertThat(processed.getMessageProperties().getDeliveryMode())
            .isEqualTo(MessageDeliveryMode.PERSISTENT);
        assertThat(processed.getMessageProperties().getMessageId())
            .isEqualTo(sentMsgs.get(0).getMessageId());

        // 验证 CorrelationData
        assertThat(corrCaptor.getAllValues().get(0)).isInstanceOf(BookChangeCorrelationData.class);
        BookChangeCorrelationData corrData = (BookChangeCorrelationData) corrCaptor.getAllValues().get(0);
        assertThat(corrData.isCompensate()).isFalse();
        assertThat(corrData.getId()).isEqualTo(sentMsgs.get(0).getMessageId());
    }

    /**
     * 2. 事务内发送：提交前不发消息，afterCommit 后真正发出
     */
    @Test
    void sendBookChangeMsgInsideTransactionShouldWaitForAfterCommit() {
        TransactionSynchronizationManager.initSynchronization();
        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            amqpMsgManager.sendBookChangeMsg(202L, AmqpConsts.BookChangeMq.EVENT_CHAPTER_DELETE);
            verifyNoInteractions(rabbitTemplate);

            for (TransactionSynchronization sync : TransactionSynchronizationManager.getSynchronizations()) {
                sync.afterCommit();
            }
            verify(rabbitTemplate, times(1)).convertAndSend(
                eq(AmqpConsts.BookChangeMq.EXCHANGE_NAME),
                eq(""),
                any(BookChangeMsgDto.class),
                any(MessagePostProcessor.class),
                any(CorrelationData.class));
        } finally {
            TransactionSynchronizationManager.clearSynchronization();
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
    }

    /**
     * 3. 发送异常时自动记录至补偿池，不向外抛异常阻断主流程
     */
    @Test
    void sendBookChangeMsgShouldRecordToCompensatePoolWhenRabbitThrows() {
        doThrow(new AmqpException("Broker unreachable")).when(rabbitTemplate).convertAndSend(
            anyString(), anyString(), any(Object.class), any(MessagePostProcessor.class),
            any(CorrelationData.class));

        amqpMsgManager.sendBookChangeMsg(303L);

        verify(hashOperations, times(1)).put(
            eq(CacheConsts.MQ_PUBLISH_FAIL_POOL_KEY), anyString(), anyString());
        verify(zSetOperations, times(1)).add(
            eq(CacheConsts.MQ_PUBLISH_FAIL_RETRY_ZSET_KEY), anyString(), anyDouble());
    }

    /**
     * 4. AMQP 开关关闭时不发送消息
     */
    @Test
    void sendBookChangeMsgShouldSkipWhenDisabled() {
        amqpMsgManager.setAmqpEnabled(false);
        amqpMsgManager.sendBookChangeMsg(404L);
        verifyNoInteractions(rabbitTemplate, stringRedisTemplate);
    }

    /**
     * 5. 补偿池退避重发、超限转入死信告警池、Confirm 成功后清理
     */
    @Test
    void compensateManagerShouldHandleRetryLifecycleAndDeadPoolEscalation() {
        BookChangeMsgDto msg = BookChangeMsgDto.builder()
            .messageId("msg-retry-1")
            .bookId(505L)
            .eventTimestamp(1000L)
            .eventType(AmqpConsts.BookChangeMq.EVENT_CHAPTER_SAVE)
            .build();

        // 首次记录失败，retryCount = 0
        when(hashOperations.get(CacheConsts.MQ_PUBLISH_FAIL_POOL_KEY, "msg-retry-1")).thenReturn(null);
        compensateManager.recordFailedPublish(msg, "BROKER_NACK");

        ArgumentCaptor<String> jsonCaptor = ArgumentCaptor.forClass(String.class);
        verify(hashOperations).put(eq(CacheConsts.MQ_PUBLISH_FAIL_POOL_KEY), eq("msg-retry-1"), jsonCaptor.capture());
        String savedJson = jsonCaptor.getValue();

        // 模拟到期拉取并准备重发
        when(zSetOperations.rangeByScore(eq(CacheConsts.MQ_PUBLISH_FAIL_RETRY_ZSET_KEY),
            eq(0d), anyDouble(), eq(0L), anyLong())).thenReturn(Set.of("msg-retry-1"));
        when(hashOperations.get(CacheConsts.MQ_PUBLISH_FAIL_POOL_KEY, "msg-retry-1")).thenReturn(savedJson);

        List<FailedPublishRecord> due = compensateManager.pollDueFailedRecords(10);
        assertThat(due).hasSize(1);
        assertThat(due.get(0).getRetryCount()).isZero();
        assertThat(compensateManager.prepareForRetry(due.get(0))).isTrue();
        assertThat(due.get(0).getRetryCount()).isEqualTo(1);

        // 模拟重发成功回调清理
        compensateManager.markCompensateSuccess("msg-retry-1");
        verify(hashOperations).delete(CacheConsts.MQ_PUBLISH_FAIL_POOL_KEY, "msg-retry-1");
        verify(zSetOperations).remove(CacheConsts.MQ_PUBLISH_FAIL_RETRY_ZSET_KEY, "msg-retry-1");

        // 模拟达到 maxRetry (3) 时转入死信告警池
        FailedPublishRecord exhausted = FailedPublishRecord.builder()
            .message(msg)
            .reason("BROKER_NACK")
            .retryCount(3)
            .firstFailTime(1000L)
            .nextRetryTime(2000L)
            .build();
        assertThat(compensateManager.prepareForRetry(exhausted)).isFalse();
        verify(hashOperations).put(eq(CacheConsts.MQ_PUBLISH_DEAD_POOL_KEY), eq("msg-retry-1"), anyString());
        verify(stringRedisTemplate, times(1)).expire(eq(CacheConsts.MQ_PUBLISH_DEAD_POOL_KEY), any(Duration.class));
        verify(rabbitTemplate, never()).convertAndSend(anyString(), anyString(), any(Object.class));
    }

}
