package io.github.xxyopen.novel.core.config;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.github.xxyopen.novel.core.constant.AmqpConsts;
import io.github.xxyopen.novel.dto.mq.BookChangeMsgDto;
import io.github.xxyopen.novel.manager.mq.BookChangeCorrelationData;
import io.github.xxyopen.novel.manager.mq.MqReliableCompensateManager;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.ExchangeBuilder;
import org.springframework.amqp.core.FanoutExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * AMQP 配置类（声明交换机/死信队列拓扑、JSON 消息转换器及 Confirm/Returns 可靠性回调）
 *
 * @author xiongxiaoyang
 * @date 2022/5/25
 */
@Configuration
@Slf4j
public class AmqpConfig {

    /**
     * 独立于全局 HTTP Jackson 配置的 MQ JSON 消息转换器（避免 write-numbers-as-strings 污染消息字段类型）
     */
    @Bean
    public MessageConverter jackson2JsonMessageConverter() {
        ObjectMapper mqObjectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
        return new Jackson2JsonMessageConverter(mqObjectMapper);
    }

    /**
     * 小说信息改变交换机（持久化 Fanout）
     */
    @Bean
    public FanoutExchange bookChangeExchange() {
        return ExchangeBuilder.fanoutExchange(AmqpConsts.BookChangeMq.EXCHANGE_NAME)
            .durable(true)
            .build();
    }

    /**
     * 小说信息改变死信交换机（持久化 Direct DLX）
     */
    @Bean
    public DirectExchange bookChangeDlxExchange() {
        return ExchangeBuilder.directExchange(AmqpConsts.BookChangeMq.DLX_EXCHANGE_NAME)
            .durable(true)
            .build();
    }

    /**
     * Elasticsearch book 索引更新队列（绑定死信交换机与死信路由键）
     */
    @Bean
    public Queue esBookUpdateQueue() {
        return QueueBuilder.durable(AmqpConsts.BookChangeMq.QUEUE_ES_UPDATE)
            .deadLetterExchange(AmqpConsts.BookChangeMq.DLX_EXCHANGE_NAME)
            .deadLetterRoutingKey(AmqpConsts.BookChangeMq.DLQ_ES_UPDATE_ROUTING_KEY)
            .build();
    }

    /**
     * Elasticsearch book 索引更新死信队列（DLQ）
     */
    @Bean
    public Queue esBookUpdateDlq() {
        return QueueBuilder.durable(AmqpConsts.BookChangeMq.DLQ_ES_UPDATE)
            .build();
    }

    /**
     * Elasticsearch book 索引更新队列绑定到小说信息改变交换机
     */
    @Bean
    public Binding esBookUpdateQueueBinding() {
        return BindingBuilder.bind(esBookUpdateQueue()).to(bookChangeExchange());
    }

    /**
     * Elasticsearch book 索引更新死信队列绑定到死信交换机
     */
    @Bean
    public Binding esBookUpdateDlqBinding() {
        return BindingBuilder.bind(esBookUpdateDlq())
            .to(bookChangeDlxExchange())
            .with(AmqpConsts.BookChangeMq.DLQ_ES_UPDATE_ROUTING_KEY);
    }

    /**
     * 在所有单例初始化完成后装配 RabbitTemplate 的 ConfirmCallback 与 ReturnsCallback，避免循环依赖
     */
    @Bean
    public SmartInitializingSingleton rabbitTemplateReliableCallbackInitializer(
        ObjectProvider<RabbitTemplate> rabbitTemplateProvider,
        MqReliableCompensateManager compensateManager,
        MessageConverter jackson2JsonMessageConverter) {
        return () -> {
            RabbitTemplate rabbitTemplate = rabbitTemplateProvider.getIfAvailable();
            if (rabbitTemplate == null) {
                return;
            }
            rabbitTemplate.setMandatory(true);
            rabbitTemplate.setMessageConverter(jackson2JsonMessageConverter);
            rabbitTemplate.setConfirmCallback((correlationData, ack, cause) -> {
                if (ack) {
                    if (correlationData != null && correlationData.getReturned() != null) {
                        log.warn(
                            "RabbitMQ 消息到达 Exchange 但未能路由至队列，已由 ReturnsCallback 接管补偿: correlationId={}",
                            correlationData.getId());
                        return;
                    }
                    if (correlationData instanceof BookChangeCorrelationData data && data.isCompensate()) {
                        compensateManager.markCompensateSuccess(data.getId());
                    }
                    return;
                }
                String correlationId = correlationData != null ? correlationData.getId() : "unknown";
                log.error("RabbitMQ 消息投递 Exchange 失败 (Confirm NACK): correlationId={}, cause={}",
                    correlationId, cause);
                if (correlationData instanceof BookChangeCorrelationData data) {
                    compensateManager.recordFailedPublish(data.getMessage(), "BROKER_NACK:" + cause);
                }
            });
            rabbitTemplate.setReturnsCallback(returned -> {
                String messageId = returned.getMessage().getMessageProperties().getMessageId();
                log.error(
                    "RabbitMQ 消息路由队列失败 (Return): replyCode={}, replyText={}, exchange={}, routingKey={}, messageId={}",
                    returned.getReplyCode(), returned.getReplyText(), returned.getExchange(),
                    returned.getRoutingKey(), messageId);
                try {
                    Object converted = jackson2JsonMessageConverter.fromMessage(returned.getMessage());
                    if (converted instanceof BookChangeMsgDto msgDto) {
                        compensateManager.recordFailedPublish(msgDto,
                            "UNROUTABLE:" + returned.getReplyCode() + ":" + returned.getReplyText());
                    }
                } catch (Exception ex) {
                    log.error("解析 RabbitMQ 退回消息失败: messageId={}", messageId, ex);
                }
            });
        };
    }

}
