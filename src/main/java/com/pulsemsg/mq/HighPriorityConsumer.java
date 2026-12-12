package com.pulsemsg.mq;

import com.pulsemsg.executor.ChannelThreadPoolManager;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.stereotype.Component;

/**
 * 高优实时通道消费者（消费 TOPIC_MSG_HIGH，承载登录验证码与系统紧急告警）。
 *
 * <p>独立 Consumer Group（pulse-high-consumer-group）与独立 Topic 实现与普通营销群发彻底物理隔离，
 * 避免 10 万条批量营销消息阻塞实时验证码；执行阶段委派给高优隔离线程池（CallerRunsPolicy 反压）。
 */
@Slf4j
@Component
@RequiredArgsConstructor
@RocketMQMessageListener(
        topic = "${pulse.mq.topic-high:TOPIC_MSG_HIGH}",
        consumerGroup = "pulse-high-consumer-group",
        consumeThreadNumber = 16,
        maxReconsumeTimes = 3
)
public class HighPriorityConsumer implements RocketMQListener<String> {

    private final MessageConsumeDispatcher consumeDispatcher;
    private final ChannelThreadPoolManager threadPoolManager;

    /**
     * 接收高优 Topic 消息并提交到高优隔离线程池执行消费。
     *
     * <p>主要处理流程：
     * 1. 记录 debug 日志标记收到高优消息；
     * 2. 通过 threadPoolManager.executeHigh 提交并同步等待执行结果（抛异常则触发 RocketMQ 阶梯重试）。
     *
     * @param message RocketMQ 推送的 JSON 消息体
     */
    @Override
    public void onMessage(String message) {
        log.debug("收到高优消息: {}", message);
        threadPoolManager.executeHigh(() -> consumeDispatcher.consume(message, "HIGH"));
    }
}
