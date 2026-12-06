package com.pulsemsg.chain;

import com.pulsemsg.entity.MsgTemplate;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

/**
 * 责任链节点 3：用户防骚扰滑动窗口频控过滤器（@Order(30)）。
 *
 * <p>排在参数渲染与黑名单之后，仅对通过前置合法性校验的消息计数，防止黑名单或非法请求消耗频控配额。
 * Day 4 先完成频控规则读取与链路占位放行；Day 5 接入 RedisLuaRateLimiter + user_sliding_window.lua 实现原子频控。
 */
@Slf4j
@Order(30)
@Component
public class UserRateLimitFilter implements MessageFilter {

    @Override
    public String name() {
        return "UserRateLimitFilter";
    }

    /**
     * 校验用户维度消息频控（Day 4 占位放行，Day 5 接入 Redis ZSet + Lua 滑动窗口）。
     *
     * <p>主要处理流程（Day 4 阶段）：
     * 1. 从 context.getTemplate() 读取 rateLimitRule JSON 字符串；
     * 2. 若模板未配置频控规则（null 或空白），直接放行返回；
     * 3. Day 4 暂记录一条 debug 日志（打印 templateCode、receiver、rateLimitRule）并放行；
     * 4. Day 5 接入 RedisLuaRateLimiter 后，若触发窗口或日上限，调用 context.block(429, "触发用户频控限制", name())。
     *
     * @param context 单条消息责任链上下文
     */
    @Override
    public void doFilter(FilterContext context) {
        // 1. 提取模板频控配置，未配置规则时直接放行
        MsgTemplate template = context.getTemplate();
        if (template == null) {
            return;
        }
        String rateLimitRuleJson = template.getRateLimitRule();
        if (rateLimitRuleJson == null || rateLimitRuleJson.isBlank()) {
            return;
        }
        // 2. Day 4 占位放行并记录规则日志（Day 5 接入 Redis ZSet + Lua 滑动窗口频控）
        log.debug("检测到用户频控规则(Day 4 占位放行): templateCode={}, receiver={}, rateLimitRule={}",
                template.getTemplateCode(),
                context.getReceiver(),
                rateLimitRuleJson);
    }
}
