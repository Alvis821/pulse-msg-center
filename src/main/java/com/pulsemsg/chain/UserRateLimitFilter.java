package com.pulsemsg.chain;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pulsemsg.entity.MsgTemplate;
import com.pulsemsg.ratelimit.RateLimitRule;
import com.pulsemsg.ratelimit.RedisLuaRateLimiter;
import com.pulsemsg.ratelimit.UserRateLimitResult;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

/**
 * 责任链节点 3：用户防骚扰滑动窗口频控过滤器（@Order(30)）。
 *
 * <p>排在参数渲染与黑名单之后，仅对通过前置合法性校验的消息计数，防止黑名单或非法请求消耗频控配额。
 * 基于 RedisLuaRateLimiter + user_sliding_window.lua 实现短窗口与 24 小时日上限的原子双阈值频控。
 */
@Slf4j
@Order(30)
@Component
@RequiredArgsConstructor
public class UserRateLimitFilter implements MessageFilter {

    private final RedisLuaRateLimiter redisLuaRateLimiter;
    private final ObjectMapper objectMapper;

    @Override
    public String name() {
        return "UserRateLimitFilter";
    }

    /**
     * 基于 Redis ZSet + Lua 滑动窗口校验用户维度消息频控。
     *
     * <p>主要处理流程：
     * 1. 从 context.getTemplate() 读取 rateLimitRule JSON，未配置时直接放行；
     * 2. 反序列化为 RateLimitRule（若 JSON 损坏则记录告警按 Fail-Open 放行）；
     * 3. 调用 redisLuaRateLimiter.tryAcquireUserQuota 原子校验短窗口与 24 小时日上限；
     * 4. 若触发任一阈值，调用 context.block(429, result.getDefaultMessage(), name()) 短路拦截。
     *
     * @param context 单条消息责任链上下文
     */
    @Override
    public void doFilter(FilterContext context) {
        // 1. 提取模板频控 JSON 配置，未配置规则时直接放行
        MsgTemplate template = context.getTemplate();
        if (template == null) {
            return;
        }
        String rateLimitRuleJson = template.getRateLimitRule();
        if (rateLimitRuleJson == null || rateLimitRuleJson.isBlank()) {
            return;
        }

        // 2. 反序列化频控规则（解析异常时 Fail-Open 放行，避免坏配置阻断核心通知）
        RateLimitRule rule;
        try {
            rule = objectMapper.readValue(rateLimitRuleJson, RateLimitRule.class);
        } catch (Exception e) {
            log.warn("频控规则 JSON 解析失败，Fail-Open 放行: templateCode={}, rateLimitRule={}",
                    template.getTemplateCode(), rateLimitRuleJson, e);
            return;
        }

        // 3. 执行 Redis ZSet + Lua 原子滑动窗口双阈值校验（若上下文携带唯一 member 则透传以便 DB 回滚补偿）
        UserRateLimitResult result = StringUtils.hasText(context.getRateLimitMember())
                ? redisLuaRateLimiter.tryAcquireUserQuota(
                        template.getTemplateCode(), context.getReceiver(), rule, context.getRateLimitMember())
                : redisLuaRateLimiter.tryAcquireUserQuota(
                        template.getTemplateCode(), context.getReceiver(), rule);

        // 4. 命中短窗口或 24 小时日上限时标记 429 拦截并给出精确原因；放行且规则生效时标记已扣减配额
        if (result != null && result != UserRateLimitResult.ALLOWED) {
            context.block(429, result.getDefaultMessage(), name());
        } else if (rule.isEffective() && StringUtils.hasText(context.getRateLimitMember())) {
            context.setRateLimitAcquired(true);
        }
    }
}
