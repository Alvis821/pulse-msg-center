package com.pulsemsg.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * 单条消息发送明细与状态机实体（对应 send_record 表）。
 */
@Data
@TableName("send_record")
public class SendRecord {

    @TableId(type = IdType.AUTO)
    private Long id;

    /** 全局业务唯一消息ID（消费幂等核心键） */
    private String bizMsgId;

    /** 关联 send_task.id */
    private Long taskId;

    /** 模板编码 */
    private String templateCode;

    /** 渠道类型：1-Mock短信 2-邮件SMTP 3-Webhook */
    private Integer channelType;

    /** 接收人标识（手机号 / 邮箱 / Webhook） */
    private String receiver;

    /** 渲染后标题 */
    private String renderedTitle;

    /** 渲染后正文 */
    private String renderedContent;

    /** 状态机：0-INIT待发 1-SUCCESS成功 2-FAILED最终失败 3-BLOCKED频控或黑名单拦截 */
    private Integer status;

    /** 失败重试次数 */
    private Integer retryCount;

    /** 最近一次失败或拦截原因 */
    private String failReason;

    /** 发送成功时间 */
    private LocalDateTime sentAt;

    private LocalDateTime createdAt;

    private LocalDateTime updatedAt;
}
