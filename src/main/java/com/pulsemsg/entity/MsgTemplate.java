package com.pulsemsg.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * 消息模板实体（对应 msg_template 表）
 */
@Data
@TableName("msg_template")
public class MsgTemplate {

    @TableId(type = IdType.AUTO)
    private Long id;

    /** 业务唯一模板编码，如 AUTH_LOGIN_CODE */
    private String templateCode;

    /** 模板名称 */
    private String name;

    /** 渠道类型：1-Mock短信 2-邮件SMTP 3-钉钉/飞书Webhook */
    private Integer channelType;

    /** 优先级：1-高优(TOPIC_MSG_HIGH) 2-普通(TOPIC_MSG_NORMAL) */
    private Integer priority;

    /** 标题模板（邮件/Webhook使用） */
    private String titleTemplate;

    /** 正文模板，支持 ${var} 占位符 */
    private String contentTemplate;

    /** 用户频控规则 JSON，如 {"windowSec":60,"maxCount":1,"dailyMax":5} */
    private String rateLimitRule;

    /** 状态：1-启用 0-禁用 */
    private Integer status;

    /** 版本号（乐观锁/缓存一致性辅助） */
    private Integer version;

    private LocalDateTime createdAt;

    private LocalDateTime updatedAt;
}
