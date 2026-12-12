package com.pulsemsg.mq;

import com.pulsemsg.executor.ChannelThreadPoolManager;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.stereotype.Component;

/**
 * 普通批量通道消费者（消费 TOPIC_MSG_NORMAL，承载营销推广与常规业务通知）。
 *
 * <p>使用独立 Consumer Group（pulse-normal-consumer-group）与普通批量隔离线程池（AbortPolicy），
 * 洪峰打满队列时抛异常触发 RocketMQ %RETRY% 阶梯退避，绝不侵占高优验证码资源。
 */
@Slf4j
@Component
@RequiredArgsConstructor
@RocketMQMessageListener(
        topic = "${pulse.mq.topic-normal:TOPIC_MSG_NORMAL}",
        consumerGroup = "pulse-normal-consumer-group",
        consumeThreadNumber = 32,
        maxReconsumeTimes = 3
)
public class NormalBatchConsumer implements RocketMQListener<String> {

    private final MessageConsumeDispatcher consumeDispatcher;
    private final ChannelThreadPoolManager threadPoolManager;

    /**
     * 接收普通批量 Topic 消息并提交到普通批量隔离线程池执行消费。
     *
     * <p>主要处理流程：
     * 1. 记录 debug 日志标记收到普通批量消息；
     * 2. 通过 threadPoolManager.executeNormal 提交并同步等待执行结果（队列满拒绝或下游失败均触发 RocketMQ 重试）。
     *
     * @param message RocketMQ 推送的 JSON 消息体
     */
    @Override
    public void onMessage(String message) {
        log.debug("收到普通批量消息: {}", message);
        threadPoolManager.executeNormal(() -> consumeDispatcher.consume(message, "NORMAL"));
    }
}
