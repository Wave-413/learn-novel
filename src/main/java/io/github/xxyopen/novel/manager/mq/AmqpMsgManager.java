package io.github.xxyopen.novel.manager.mq;

import io.github.xxyopen.novel.core.constant.AmqpConsts;
import io.github.xxyopen.novel.dto.mq.BookChangeMsgDto;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.util.StringUtils;

import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

/**
 * AMQP 消息管理类（事务提交后发送 + 持久化消息 + 单调递增版本号 + 失败自动入补偿池）
 *
 * @author xiongxiaoyang
 * @date 2022/5/25
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class AmqpMsgManager {

    private final RabbitTemplate rabbitTemplate;

    private final MqReliableCompensateManager compensateManager;

    private final AtomicLong lastEventTimestamp = new AtomicLong(0L);

    @Value("${spring.amqp.enabled:false}")
    private boolean amqpEnabled;

    void setAmqpEnabled(boolean amqpEnabled) {
        this.amqpEnabled = amqpEnabled;
    }

    /**
     * 发送小说信息改变消息（默认通用事件类型）
     */
    public void sendBookChangeMsg(Long bookId) {
        sendBookChangeMsg(bookId, AmqpConsts.BookChangeMq.EVENT_BOOK_CHANGE);
    }

    /**
     * 发送带明确事件类型的小说信息改变消息（事务提交后再投递）
     *
     * @param bookId    小说 ID
     * @param eventType 变更事件类型
     */
    public void sendBookChangeMsg(Long bookId, String eventType) {
        if (!amqpEnabled || bookId == null) {
            return;
        }
        BookChangeMsgDto msgDto = BookChangeMsgDto.builder()
            .messageId(UUID.randomUUID().toString())
            .bookId(bookId)
            .eventTimestamp(nextEventTimestamp())
            .eventType(StringUtils.hasText(eventType) ? eventType : AmqpConsts.BookChangeMq.EVENT_BOOK_CHANGE)
            .build();
        sendAmqpMessage(msgDto);
    }

    /**
     * 由生产者失败补偿任务调用，重发已有 {@link BookChangeMsgDto}（保留原 messageId 与 eventTimestamp）
     *
     * @param msgDto 原消息体
     * @return true-已调用发送等待 Confirm 回调；false-发送阶段即抛出异常已回落补偿池
     */
    public boolean resendBookChangeMsg(BookChangeMsgDto msgDto) {
        if (!amqpEnabled || msgDto == null || msgDto.getBookId() == null) {
            return false;
        }
        if (!StringUtils.hasText(msgDto.getMessageId())) {
            msgDto.setMessageId(UUID.randomUUID().toString());
        }
        if (msgDto.getEventTimestamp() == null) {
            msgDto.setEventTimestamp(nextEventTimestamp());
        }
        return doSendBookChangeMsg(msgDto, true);
    }

    private void sendAmqpMessage(BookChangeMsgDto msgDto) {
        // 如果在事务中则在事务执行完成后再发送，否则可以直接发送
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            TransactionSynchronizationManager.registerSynchronization(
                new TransactionSynchronization() {
                    @Override
                    public void afterCommit() {
                        doSendBookChangeMsg(msgDto, false);
                    }
                });
            return;
        }
        doSendBookChangeMsg(msgDto, false);
    }

    private boolean doSendBookChangeMsg(BookChangeMsgDto msgDto, boolean compensate) {
        BookChangeCorrelationData correlationData = new BookChangeCorrelationData(
            msgDto, AmqpConsts.BookChangeMq.EXCHANGE_NAME, "", compensate);
        try {
            rabbitTemplate.convertAndSend(
                AmqpConsts.BookChangeMq.EXCHANGE_NAME,
                "",
                msgDto,
                message -> {
                    message.getMessageProperties().setDeliveryMode(MessageDeliveryMode.PERSISTENT);
                    message.getMessageProperties().setMessageId(msgDto.getMessageId());
                    return message;
                },
                correlationData);
            return true;
        } catch (Exception ex) {
            log.error("发送小说变更 MQ 消息异常，转入补偿池: messageId={}, bookId={}, eventType={}",
                msgDto.getMessageId(), msgDto.getBookId(), msgDto.getEventType(), ex);
            compensateManager.recordFailedPublish(msgDto, "SEND_EXCEPTION:" + ex.getMessage());
            return false;
        }
    }

    private long nextEventTimestamp() {
        return lastEventTimestamp.accumulateAndGet(System.currentTimeMillis(),
            (prev, now) -> now > prev ? now : prev + 1);
    }

}
