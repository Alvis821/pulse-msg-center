package com.pulsemsg.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

/**
 * 消息发送统一返回结果（同时适配单发与批量群发）。
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class MessageSendResp {

    /** 批次任务编号 */
    private String taskNo;

    /** 批次任务主键 ID */
    private Long taskId;

    /** 接收人总数 */
    private int totalCount;

    /** 成功数（V1 同步发送成功数） */
    private int successCount;

    /** 失败数（下游发送异常数） */
    private int failCount;

    /** 前置责任链拦截数（黑名单 / 敏感词 / 频控 / 参数非法） */
    private int blockedCount;

    /** 逐条发送/拦截明细 */
    private List<RecordResult> results;

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class RecordResult {
        private String bizMsgId;
        private String receiver;
        private Integer status;
        private String failReason;
    }
}
