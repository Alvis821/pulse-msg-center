package com.pulsemsg.channel;

import com.pulsemsg.common.enums.ChannelType;
import com.pulsemsg.mq.MqMessagePayload;

/**
 * 下游消息发送渠道策略接口（策略模式核心抽象）。
 *
 * <p>新增渠道（如企业微信、App Push）只需新增实现类并标注 @Component，
 * ChannelSenderFactory 会通过 Spring IoC 自动注册路由，无需修改消费调度老代码（开闭原则）。
 */
public interface ChannelSender {

    /**
     * 返回当前策略负责处理的渠道类型枚举。
     *
     * @return 渠道类型（MOCK_SMS / EMAIL / WEBHOOK）
     */
    ChannelType supportChannel();

    /**
     * 执行单条消息的真实下游触达；发送失败时抛出 RuntimeException 交由上层触发 RocketMQ 阶梯重试。
     *
     * @param payload 反序列化后的 MQ 消息载荷
     */
    void send(MqMessagePayload payload);
}
