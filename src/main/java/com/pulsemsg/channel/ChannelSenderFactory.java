package com.pulsemsg.channel;

import com.pulsemsg.common.enums.ChannelType;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;

/**
 * 下游渠道发送策略工厂（策略 + 工厂模式，消除 if-else 渠道分支）。
 *
 * <p>启动时借助 Spring IoC 自动注入全部 ChannelSender 实现类并按 ChannelType 注册到只读路由表，
 * 运行期按渠道编码 O(1) 定位对应发送器。
 */
@Slf4j
@Component
public class ChannelSenderFactory {

    private final Map<ChannelType, ChannelSender> senderMap;

    /**
     * 通过 Spring 注入的全部 ChannelSender 构建不可变渠道路由表。
     *
     * <p>主要处理流程：
     * 1. 创建 EnumMap<>(ChannelType.class)（键为枚举时比 HashMap 更快更省内存）；
     * 2. 遍历 senders：校验 sender.supportChannel() 非 null；若存在重复注册同一渠道，直接抛出 IllegalStateException 快速失败；
     * 3. 使用 Collections.unmodifiableMap(...) 包装后赋值给 senderMap，并打一条 info 日志输出已注册渠道列表。
     *
     * @param senders Spring 容器扫描到的全部渠道发送策略 Bean
     */
    public ChannelSenderFactory(List<ChannelSender> senders) {
        Map<ChannelType, ChannelSender> map = new EnumMap<>(ChannelType.class);
        if (senders != null) {
            for (ChannelSender sender : senders) {
                if (sender == null) {
                    continue;
                }
                ChannelType channel = sender.supportChannel();
                if (channel == null) {
                    throw new IllegalStateException(
                            "ChannelSender[" + sender.getClass().getName() + "] 的 supportChannel() 返回 null");
                }

                ChannelSender previous = map.put(channel, sender);
                if (previous != null) {
                    throw new IllegalStateException(String.format(
                            "渠道[%s]存在重复注册: %s 与 %s",
                            channel, previous.getClass().getName(), sender.getClass().getName()));
                }
        }

        }
        this.senderMap = Collections.unmodifiableMap(map);
        log.info("ChannelSenderFactory 初始化完成，已注册渠道: {}", this.senderMap.keySet());
    }

    /**
     * 按渠道编码路由获取对应的 ChannelSender 策略实现。
     *
     * <p>主要处理流程：
     * 1. 若 channelTypeCode 为 null，抛出 IllegalArgumentException("channelType 不能为空")；
     * 2. 调用 ChannelType.fromCode(channelTypeCode) 映射为强类型枚举；
     * 3. 从 senderMap.get(type) 取出策略实现，若为 null 抛出 IllegalArgumentException("暂不支持的发送渠道: " + type)。
     *
     * @param channelTypeCode 渠道编码（1-Mock短信 2-邮件 3-Webhook）
     * @return 对应渠道的发送策略实现
     */
    public ChannelSender getSender(Integer channelTypeCode) {
        if(channelTypeCode == null) throw new IllegalArgumentException("channelType 不能为空");
        ChannelType type = ChannelType.fromCode(channelTypeCode);
        ChannelSender channelSender = senderMap.get(type);
        if (channelSender == null) throw new IllegalArgumentException("暂不支持的发送渠道: " + type);
        return channelSender;
    }
}
