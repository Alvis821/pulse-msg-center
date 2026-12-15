package com.pulsemsg.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * 死信队列异常告警与人工补偿记录实体（对应 dlq_alert_log 表）。
 */
@Data
@TableName("dlq_alert_log")
public class DlqAlertLog {

    /** 处理状态常量：0-待处理 1-已重放 2-已忽略 */
    public static final int HANDLE_PENDING = 0;
    public static final int HANDLE_REPLAYED = 1;
    public static final int HANDLE_IGNORED = 2;

    @TableId(type = IdType.AUTO)
    private Long id;

    /** 全局业务唯一消息 ID（关联 send_record.biz_msg_id） */
    private String bizMsgId;

    /** RocketMQ 原始或死信 msgId */
    private String mqMsgId;

    /** 原始投递 Topic（TOPIC_MSG_HIGH / TOPIC_MSG_NORMAL） */
    private String originalTopic;

    /** 渠道类型：1-Mock短信 2-邮件SMTP 3-Webhook */
    private Integer channelType;

    /** 接收人标识（手机号 / 邮箱 / Webhook） */
    private String receiver;

    /** 完整 MqMessagePayload JSON 载荷，供人工一键重放使用 */
    private String payload;

    /** 最终异常原因或失败栈摘要 */
    private String errorMessage;

    /** 处理状态：0-待处理 1-已重放 2-已忽略 */
    private Integer handleStatus;

    private LocalDateTime createdAt;

    private LocalDateTime updatedAt;
}
