package com.pulsemsg.mq;

import com.pulsemsg.common.enums.Priority;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.apache.rocketmq.spring.support.RocketMQHeaders;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Component;

/**
 * RocketMQ 优先级路由生产者。
 *
 * <p>负责按消息优先级路由至 TOPIC_MSG_HIGH（高优验证码/告警）或 TOPIC_MSG_NORMAL（普通营销/通知），
 * 并在消息头携带业务键 KEYS 便于排查追踪。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class MessageProducer {

    private final RocketMQTemplate rocketMQTemplate;

    @Value("${pulse.mq.topic-high:TOPIC_MSG_HIGH}")
    private String topicHigh;

    @Value("${pulse.mq.topic-normal:TOPIC_MSG_NORMAL}")
    private String topicNormal;

    /**
     * 根据模板优先级决定目标 RocketMQ Topic。
     *
     * <p>主要处理流程：
     * 1. 若 priority 等于 Priority.HIGH.getCode()（1），返回 topicHigh；
     * 2. 否则返回 topicNormal。
     *
     * @param priority 模板优先级编码（1-高优 2-普通）
     * @return 目标 Topic 名称
     */
    public String resolveTopic(Integer priority) {
        // 用常量 equals 比较包装类，避免 priority 为 null 时自动拆箱报 NPE
        if (Integer.valueOf(Priority.HIGH.getCode()).equals(priority)) {
            return topicHigh;
        }
        return topicNormal;
    }

    /**
     * 同步投递消息至 RocketMQ 并校验发送状态。
     *
     * <p>主要处理流程：
     * 1. 拼接目标地址 destination = (tag 非空白) ? topic + ":" + tag : topic；
     * 2. 使用 MessageBuilder.withPayload(payloadJson).setHeader(RocketMQHeaders.KEYS, bizMsgId).build() 构造消息；
     * 3. 调用 rocketMQTemplate.syncSend(destination, message, 3000) 同步发送并等待 Broker 确认；
     * 4. 若返回结果为 null 或 sendStatus != SendStatus.SEND_OK，抛出 IllegalStateException 交由 Outbox 重试补偿；
     * 5. 发送成功记录 debug 日志（包含 destination、bizMsgId、msgId）。
     *
     * @param topic       目标 Topic
     * @param tag         渠道 Tag（SMS / EMAIL / WEBHOOK）
     * @param bizMsgId    业务唯一消息 ID（写入 RocketMQ KEYS）
     * @param payloadJson 序列化后的 MqMessagePayload JSON
     */
    public void sendSync(String topic, String tag, String bizMsgId, String payloadJson) {
        // 1. 校验 Topic 非空并拼接 destination（topic:tag）
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("RocketMQ topic 不能为空");
        }
        String destination = (tag != null && !tag.isBlank()) ? topic.trim() + ":" + tag.trim() : topic.trim();

        // 2. 构造带 RocketMQ KEYS 头的标准 Spring Message（便于控制台按 bizMsgId 精准追踪）
        Message<String> msg = MessageBuilder.withPayload(payloadJson)
                .setHeader(RocketMQHeaders.KEYS, bizMsgId)
                .build();

        // 3. 同步发送等待 Broker 确认（超时 3000ms），非 SEND_OK 抛异常交由 Outbox 重试
        SendResult res = rocketMQTemplate.syncSend(destination, msg, 3000);
        SendStatus status = (res == null) ? null : res.getSendStatus();
        if (status != SendStatus.SEND_OK) {
            throw new IllegalStateException(
                    "RocketMQ 发送失败, destination=" + destination
                            + ", bizMsgId=" + bizMsgId
                            + ", status=" + status
                            + ", result=" + res);
        }
        log.debug("RocketMQ 发送成功, destination={}, bizMsgId={}, msgId={}", destination, bizMsgId, res.getMsgId());
    }
}
