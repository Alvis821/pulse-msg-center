SET NAMES utf8mb4;

CREATE DATABASE IF NOT EXISTS pulse_msg DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;
USE pulse_msg;

-- 1. 消息模板表（多级缓存数据源：Caffeine -> Redis -> MySQL）
CREATE TABLE IF NOT EXISTS msg_template (
    id               BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '主键',
    template_code    VARCHAR(64)     NOT NULL COMMENT '业务唯一模板编码，如 AUTH_LOGIN_CODE',
    name             VARCHAR(128)    NOT NULL COMMENT '模板名称',
    channel_type     TINYINT         NOT NULL COMMENT '渠道类型：1-Mock短信 2-邮件SMTP 3-钉钉/飞书Webhook',
    priority         TINYINT         NOT NULL DEFAULT 2 COMMENT '优先级：1-高优(TOPIC_MSG_HIGH) 2-普通(TOPIC_MSG_NORMAL)',
    title_template   VARCHAR(256)    NOT NULL DEFAULT '' COMMENT '标题模板（邮件/Webhook使用）',
    content_template TEXT            NOT NULL COMMENT '正文模板，支持 ${var} 占位符',
    rate_limit_rule  JSON                     COMMENT '用户频控规则 JSON，如 {"windowSec":60,"maxCount":1,"dailyMax":5}',
    status           TINYINT         NOT NULL DEFAULT 1 COMMENT '状态：1-启用 0-禁用',
    version          INT             NOT NULL DEFAULT 1 COMMENT '版本号（乐观锁/缓存一致性辅助）',
    created_at       DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at       DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    UNIQUE KEY uk_template_code (template_code),
    KEY idx_channel_status (channel_type, status)
) ENGINE=InnoDB COMMENT='消息模板配置表';

-- 2. 批量发送主任务表
CREATE TABLE IF NOT EXISTS send_task (
    id            BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '主键',
    task_no       VARCHAR(64)     NOT NULL COMMENT '批次任务唯一编号',
    template_code VARCHAR(64)     NOT NULL COMMENT '关联模板编码',
    channel_type  TINYINT         NOT NULL COMMENT '渠道类型',
    priority      TINYINT         NOT NULL COMMENT '优先级',
    total_count   INT             NOT NULL DEFAULT 0 COMMENT '目标接收人总数',
    success_count INT             NOT NULL DEFAULT 0 COMMENT '成功数',
    fail_count    INT             NOT NULL DEFAULT 0 COMMENT '失败数',
    status        TINYINT         NOT NULL DEFAULT 0 COMMENT '0-待执行 1-执行中 2-已完成 3-部分失败',
    created_by    VARCHAR(64)     NOT NULL DEFAULT 'system' COMMENT '调用方标识',
    created_at    DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at    DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    UNIQUE KEY uk_task_no (task_no),
    KEY idx_created_at (created_at)
) ENGINE=InnoDB COMMENT='消息发送批次任务表';

-- 3. 单条消息发送明细表（消费幂等 + 状态机核心表）
CREATE TABLE IF NOT EXISTS send_record (
    id               BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '主键',
    biz_msg_id       VARCHAR(64)     NOT NULL COMMENT '全局业务唯一消息ID（幂等核心键）',
    task_id          BIGINT UNSIGNED NOT NULL COMMENT '关联 send_task.id',
    template_code    VARCHAR(64)     NOT NULL COMMENT '模板编码',
    channel_type     TINYINT         NOT NULL COMMENT '渠道类型',
    receiver         VARCHAR(128)    NOT NULL COMMENT '接收者（手机号/邮箱/机器人标识）',
    rendered_title   VARCHAR(256)    NOT NULL DEFAULT '' COMMENT '渲染后标题',
    rendered_content TEXT            NOT NULL COMMENT '渲染后正文',
    status           TINYINT         NOT NULL DEFAULT 0 COMMENT '状态机：0-INIT待发 1-SUCCESS成功 2-FAILED最终失败 3-BLOCKED频控拦截',
    retry_count      INT             NOT NULL DEFAULT 0 COMMENT '失败重试次数',
    fail_reason      VARCHAR(512)    NOT NULL DEFAULT '' COMMENT '最近一次失败原因',
    sent_at          DATETIME                 COMMENT '发送成功时间',
    created_at       DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at       DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    UNIQUE KEY uk_biz_msg_id (biz_msg_id),
    KEY idx_task_status (task_id, status),
    KEY idx_receiver_created (receiver, created_at),
    KEY idx_tpl_status_created (template_code, status, created_at)
) ENGINE=InnoDB COMMENT='单条消息发送明细与状态机表';

-- 4. Outbox 本地消息表（保证本地事务写库与发 MQ 原子性）
CREATE TABLE IF NOT EXISTS local_message (
    id              BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '主键',
    biz_msg_id      VARCHAR(64)     NOT NULL COMMENT '关联 send_record.biz_msg_id',
    topic           VARCHAR(64)     NOT NULL COMMENT '目标 RocketMQ Topic',
    tag             VARCHAR(32)     NOT NULL COMMENT '目标 Tag（渠道标识）',
    payload         JSON            NOT NULL COMMENT '投递给 MQ 的精简消息体',
    status          TINYINT         NOT NULL DEFAULT 0 COMMENT '0-PENDING待投递 1-SENT已投递 2-DEAD超限放弃',
    retry_count     INT             NOT NULL DEFAULT 0 COMMENT '投递重试次数',
    next_retry_time DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '下次扫表补偿时间',
    created_at      DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at      DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    UNIQUE KEY uk_biz_msg_id (biz_msg_id),
    KEY idx_status_next_retry (status, next_retry_time)
) ENGINE=InnoDB COMMENT='Outbox 本地消息表（事务防丢补偿）';

-- 5. 死信队列异常告警与人工重放表
CREATE TABLE IF NOT EXISTS dlq_alert_log (
    id             BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '主键',
    biz_msg_id     VARCHAR(64)     NOT NULL COMMENT '业务消息ID',
    mq_msg_id      VARCHAR(128)    NOT NULL DEFAULT '' COMMENT 'RocketMQ 原始 msgId',
    original_topic VARCHAR(64)     NOT NULL COMMENT '原 Topic',
    channel_type   TINYINT         NOT NULL COMMENT '渠道类型',
    receiver       VARCHAR(128)    NOT NULL COMMENT '接收者',
    payload        JSON            NOT NULL COMMENT '完整消息体，支持人工一键重放',
    error_message  TEXT            NOT NULL COMMENT '最终异常栈或失败原因',
    handle_status  TINYINT         NOT NULL DEFAULT 0 COMMENT '0-待处理 1-已重放 2-已忽略',
    created_at     DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at     DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    KEY idx_biz_msg_id (biz_msg_id),
    KEY idx_handle_status_created (handle_status, created_at)
) ENGINE=InnoDB COMMENT='死信异常告警与人工补偿表';

-- 初始测试模板数据
INSERT IGNORE INTO msg_template (template_code, name, channel_type, priority, title_template, content_template, rate_limit_rule)
VALUES
('AUTH_LOGIN_CODE', '登录验证码(Mock短信)', 1, 1, '', '【PulseMsg】您的登录验证码为 ${code}，5分钟内有效，请勿泄露。', '{"windowSec":60,"maxCount":1,"dailyMax":10}'),
('MARKETING_NOTICE', '活动通知(批量Mock短信)', 1, 2, '', '【PulseMsg】亲爱的 ${user}，您有一张专属优惠券待查收：${detail}', '{"windowSec":300,"maxCount":1,"dailyMax":5}'),
('SYS_ALERT_EMAIL', '系统告警(真实邮件)', 2, 1, '【PulseMsg告警】${service} 异常通知', '服务 ${service} 触发告警：${detail}，请及时排查。', '{"windowSec":60,"maxCount":3,"dailyMax":50}'),
('AGENT_ALERT_WEBHOOK', 'Agent排障告警(Webhook)', 3, 1, '【慢SQL/异常诊断告警】', '服务：${service}\n根因分析：${reason}\n建议操作：${suggestion}', '{"windowSec":30,"maxCount":5,"dailyMax":100}');
