package com.pulsemsg.mq;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 投递至 RocketMQ 的精简消息体（同时持久化于 local_message.payload）。
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class MqMessagePayload {

    /** 全局业务唯一消息 ID（消费者幂等核心键） */
    private String bizMsgId;

    /** 关联批次主任务 ID */
    private Long taskId;

    /** 模板编码 */
    private String templateCode;

    /** 渠道类型编码：1-Mock短信 2-邮件SMTP 3-Webhook */
    private Integer channelType;

    /** 优先级：1-高优 2-普通 */
    private Integer priority;

    /** 接收人标识 */
    private String receiver;

    /** 已渲染标题 */
    private String renderedTitle;

    /** 已渲染正文 */
    private String renderedContent;
}
