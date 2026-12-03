package io.github.xxyopen.novel.manager.mq;

import io.github.xxyopen.novel.dto.mq.BookChangeMsgDto;
import lombok.Getter;
import org.springframework.amqp.rabbit.connection.CorrelationData;

/**
 * 携带小说变更消息上下文的 RabbitMQ Publisher Confirm 关联对象
 *
 * @author xiongxiaoyang
 * @date 2026/12/02
 */
@Getter
public class BookChangeCorrelationData extends CorrelationData {

    /**
     * 原始业务消息体（Confirm NACK 时直接进入补偿池重发）
     */
    private final BookChangeMsgDto message;

    /**
     * 目标交换机
     */
    private final String exchange;

    /**
     * 路由键
     */
    private final String routingKey;

    /**
     * 是否来自生产者失败补偿池的重发消息（仅重发确认成功时才执行补偿池清理，避免正常路径产生额外 Redis 开销）
     */
    private final boolean compensate;

    public BookChangeCorrelationData(BookChangeMsgDto message, String exchange, String routingKey,
        boolean compensate) {
        super(message != null ? message.getMessageId() : null);
        this.message = message;
        this.exchange = exchange;
        this.routingKey = routingKey;
        this.compensate = compensate;
    }

}
