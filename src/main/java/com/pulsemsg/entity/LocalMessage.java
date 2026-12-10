package com.pulsemsg.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * Outbox 本地消息表实体（对应 local_message 表，保证本地事务写库与投递 MQ 最终一致）。
 */
@Data
@TableName("local_message")
public class LocalMessage {

    /** 状态常量：0-待投递 1-已投递 2-超过最大重试次数放弃 */
    public static final int STATUS_PENDING = 0;
    public static final int STATUS_SENT = 1;
    public static final int STATUS_DEAD = 2;

    @TableId(type = IdType.AUTO)
    private Long id;

    /** 关联 send_record.biz_msg_id（表级唯一索引） */
    private String bizMsgId;

    /** 目标 RocketMQ Topic（TOPIC_MSG_HIGH / TOPIC_MSG_NORMAL） */
    private String topic;

    /** 目标 Tag（SMS / EMAIL / WEBHOOK） */
    private String tag;

    /** 投递给 MQ 的精简 JSON 消息体（MqMessagePayload） */
    private String payload;

    /** 投递状态：0-PENDING 1-SENT 2-DEAD */
    private Integer status;

    /** 已重试投递次数 */
    private Integer retryCount;

    /** 下次扫表补偿时间（配合 status 命中联合索引 idx_status_next_retry） */
    private LocalDateTime nextRetryTime;

    private LocalDateTime createdAt;

    private LocalDateTime updatedAt;
}
