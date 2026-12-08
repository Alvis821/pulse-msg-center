package com.pulsemsg.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * 批量发送主任务实体（对应 send_task 表）。
 */
@Data
@TableName("send_task")
public class SendTask {

    @TableId(type = IdType.AUTO)
    private Long id;

    /** 批次任务唯一编号 */
    private String taskNo;

    /** 关联模板编码 */
    private String templateCode;

    /** 渠道类型：1-Mock短信 2-邮件SMTP 3-Webhook */
    private Integer channelType;

    /** 优先级：1-高优 2-普通 */
    private Integer priority;

    /** 目标接收人总数 */
    private Integer totalCount;

    /** 发送成功数 */
    private Integer successCount;

    /** 发送失败或拦截数 */
    private Integer failCount;

    /** 任务状态：0-待执行 1-执行中 2-已完成 3-部分失败 */
    private Integer status;

    /** 调用方标识 */
    private String createdBy;

    private LocalDateTime createdAt;

    private LocalDateTime updatedAt;
}
