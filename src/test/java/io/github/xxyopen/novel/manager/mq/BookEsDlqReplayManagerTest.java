package io.github.xxyopen.novel.manager.mq;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.GetResponse;
import io.github.xxyopen.novel.core.constant.AmqpConsts;
import io.github.xxyopen.novel.manager.mq.BookEsDlqReplayManager.DlqReplayResult;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.amqp.rabbit.core.ChannelCallback;
import org.springframework.amqp.rabbit.core.RabbitTemplate;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@link BookEsDlqReplayManager} 单元测试
 *
 * @author xiongxiaoyang
 * @date 2026/12/02
 */
@ExtendWith(MockitoExtension.class)
class BookEsDlqReplayManagerTest {

    @Mock
    private RabbitTemplate rabbitTemplate;

    @Mock
    private Channel channel;

    private BookEsDlqReplayManager replayManager;

    @BeforeEach
    void setUp() {
        replayManager = new BookEsDlqReplayManager(rabbitTemplate);
    }

    /**
     * 1. 批量从 DLQ 拉取死信消息并精确重投回业务消费队列
     */
    @Test
    @SuppressWarnings("unchecked")
    void replayDlqMessagesShouldRepublishAndAckEachMessage() throws Exception {
        GetResponse msg1 = buildGetResponse(11L, "{\"bookId\":1}");
        GetResponse msg2 = buildGetResponse(12L, "{\"bookId\":2}");
        AMQP.Queue.DeclareOk declareOk = mock(AMQP.Queue.DeclareOk.class);
        when(declareOk.getMessageCount()).thenReturn(0);

        when(rabbitTemplate.execute(any(ChannelCallback.class))).thenAnswer(invocation -> {
            ChannelCallback<DlqReplayResult> callback = invocation.getArgument(0);
            return callback.doInRabbit(channel);
        });
        when(channel.basicGet(AmqpConsts.BookChangeMq.DLQ_ES_UPDATE, false))
            .thenReturn(msg1, msg2, null);
        when(channel.queueDeclarePassive(AmqpConsts.BookChangeMq.DLQ_ES_UPDATE)).thenReturn(declareOk);

        DlqReplayResult result = replayManager.replayDlqMessages(100);

        assertThat(result.replayedCount()).isEqualTo(2);
        assertThat(result.failedCount()).isZero();
        assertThat(result.remainingDlqCount()).isZero();

        verify(channel, times(2)).basicPublish(
            eq(""), eq(AmqpConsts.BookChangeMq.QUEUE_ES_UPDATE), any(AMQP.BasicProperties.class), any(byte[].class));
        verify(channel).basicAck(11L, false);
        verify(channel).basicAck(12L, false);
    }

    /**
     * 2. 重投过程中发生异常时应将当前消息放回 DLQ（requeue=true）并中止本轮，防止丢消息
     */
    @Test
    @SuppressWarnings("unchecked")
    void replayDlqMessagesShouldRequeueAndAbortWhenPublishFails() throws Exception {
        GetResponse msg1 = buildGetResponse(21L, "{\"bookId\":1}");
        GetResponse msg2 = buildGetResponse(22L, "{\"bookId\":2}");
        AMQP.Queue.DeclareOk declareOk = mock(AMQP.Queue.DeclareOk.class);
        when(declareOk.getMessageCount()).thenReturn(1);

        when(rabbitTemplate.execute(any(ChannelCallback.class))).thenAnswer(invocation -> {
            ChannelCallback<DlqReplayResult> callback = invocation.getArgument(0);
            return callback.doInRabbit(channel);
        });
        when(channel.basicGet(AmqpConsts.BookChangeMq.DLQ_ES_UPDATE, false)).thenReturn(msg1, msg2);
        // 第 1 条正常重投，第 2 条抛异常
        doNothing()
            .doThrow(new IOException("publish error"))
            .when(channel)
            .basicPublish(eq(""), eq(AmqpConsts.BookChangeMq.QUEUE_ES_UPDATE), any(), any(byte[].class));
        when(channel.queueDeclarePassive(AmqpConsts.BookChangeMq.DLQ_ES_UPDATE)).thenReturn(declareOk);

        DlqReplayResult result = replayManager.replayDlqMessages(10);

        assertThat(result.replayedCount()).isEqualTo(1);
        assertThat(result.failedCount()).isEqualTo(1);
        assertThat(result.remainingDlqCount()).isEqualTo(1L);
        verify(channel).basicAck(21L, false);
        verify(channel).basicNack(22L, false, true);
    }

    private GetResponse buildGetResponse(long deliveryTag, String bodyJson) {
        Envelope envelope = new Envelope(deliveryTag, false, AmqpConsts.BookChangeMq.DLX_EXCHANGE_NAME,
            AmqpConsts.BookChangeMq.DLQ_ES_UPDATE_ROUTING_KEY);
        AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
            .contentType("application/json")
            .deliveryMode(2)
            .build();
        return new GetResponse(envelope, props, bodyJson.getBytes(StandardCharsets.UTF_8), 0);
    }

}
