package com.pulsemsg.mq;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * 高优通道死信队列消费者（监听 %DLQ%pulse-high-consumer-group）。
 *
 * <p>专门接收高优验证码/告警消息在 3 次阶梯重试耗尽后转入死信队列的消息，委托 DlqAlertService 落库告警。
 */
@Slf4j
@Component
@RequiredArgsConstructor
@RocketMQMessageListener(
        topic = "%DLQ%pulse-high-consumer-group",
        consumerGroup = "pulse-high-dlq-consumer-group",
        consumeThreadNumber = 2,
        maxReconsumeTimes = 2
)
public class HighDlqAlertConsumer implements RocketMQListener<MessageExt> {

    private final DlqAlertService dlqAlertService;

    @Value("${pulse.mq.topic-high:TOPIC_MSG_HIGH}")
    private String topicHigh;

    /**
     * 接收高优通道死信消息并委派给 DlqAlertService 收口与告警落库。
     *
     * @param message RocketMQ 死信消息对象
     */
    @Override
    public void onMessage(MessageExt message) {
        log.warn("高优死信消费者收到死信消息，msgId={}, reconsumeTimes={}",
                message != null ? message.getMsgId() : null,
                message != null ? message.getReconsumeTimes() : null);
        dlqAlertService.handleDeadLetter(message, topicHigh);
    }
}
