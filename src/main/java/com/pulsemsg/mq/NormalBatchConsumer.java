package com.pulsemsg.mq;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.stereotype.Component;

/**
 * 普通批量通道消费者（消费 TOPIC_MSG_NORMAL，承载营销推广与常规业务通知）。
 *
 * <p>使用独立 Consumer Group（pulse-normal-consumer-group），与高优实时通道彻底隔离。
 */
@Slf4j
@Component
@RequiredArgsConstructor
@RocketMQMessageListener(
        topic = "${pulse.mq.topic-normal:TOPIC_MSG_NORMAL}",
        consumerGroup = "pulse-normal-consumer-group",
        maxReconsumeTimes = 3
)
public class NormalBatchConsumer implements RocketMQListener<String> {

    private final MessageConsumeDispatcher consumeDispatcher;

    /**
     * 接收普通批量 Topic 消息并委派给 MessageConsumeDispatcher 执行消费。
     *
     * <p>主要处理流程：
     * 1. 记录 debug 日志标记收到普通批量消息；
     * 2. 调用 consumeDispatcher.consume(message, "NORMAL") 执行投递（抛异常则触发 RocketMQ 阶梯重试）。
     *
     * @param message RocketMQ 推送的 JSON 消息体
     */
    @Override
    public void onMessage(String message) {
        log.debug("收到普通批量信息：{} ", message);
        consumeDispatcher.consume(message, "NORMAL");
    }
}
