package com.pulsemsg.chain;

import com.pulsemsg.entity.MsgTemplate;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.Map;

/**
 * 责任链单条消息流转上下文。
 *
 * <p>贯穿整条前置过滤器链，承载入参信息、占位符渲染产物以及短路拦截状态。
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class FilterContext {

    /** 已从多级缓存加载的消息模板 */
    private MsgTemplate template;

    /** 目标接收人（手机号 / 邮箱 / Webhook 标识） */
    private String receiver;

    /** 模板占位符替换参数，如 {"code": "123456"} */
    private Map<String, String> params;

    /** ParamRenderFilter 渲染后的最终标题 */
    private String renderedTitle;

    /** ParamRenderFilter 渲染后的最终正文 */
    private String renderedContent;

    /** 是否已被责任链拦截（为 true 时后续过滤器短路跳过） */
    private boolean blocked;

    /** 拦截业务码（400 参数/模板异常、403 黑名单/敏感词、429 频控拦截） */
    private Integer blockCode;

    /** 拦截原因明细（后续写入 send_record.fail_reason） */
    private String blockReason;

    /** 触发拦截的过滤器名称 */
    private String blockedBy;

    /** 本次用户频控扣减写入 Redis ZSet 的唯一成员 ID（用于 DB 事务回滚时精准 ZREM 补偿） */
    private String rateLimitMember;

    /** 本次请求是否已真实扣减了有效用户频控配额 */
    private boolean rateLimitAcquired;

    /**
     * 标记当前消息被拦截并记录归因信息，供执行器立即短路后续节点。
     *
     * @param code       拦截业务码（如 400 / 403 / 429）
     * @param reason     可读的拦截原因
     * @param filterName 触发拦截的过滤器名称
     */
    public void block(int code, String reason, String filterName) {
        this.blocked = true;
        this.blockCode = code;
        this.blockReason = reason;
        this.blockedBy = filterName;
    }
}
