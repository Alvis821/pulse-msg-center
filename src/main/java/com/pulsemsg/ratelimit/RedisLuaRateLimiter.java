package com.pulsemsg.ratelimit;

import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scripting.support.ResourceScriptSource;
import org.springframework.stereotype.Component;

import java.util.Collections;
import java.util.UUID;

/**
 * Redis + Lua 原子限流与频控执行器。
 *
 * <p>Day 5 承载基于 ZSet 的用户防骚扰滑动窗口频控（user_sliding_window.lua）；
 * Day 11 将在本类中扩展下游短信渠道令牌桶限流（channel_token_bucket.lua）。
 */
@Slf4j
@Component
public class RedisLuaRateLimiter {

    /** 用户滑动窗口频控 Key 前缀：pulse:rl:user:{templateCode}:{receiver} */
    private static final String USER_KEY_PREFIX = "pulse:rl:user:";

    /** 默认 24 小时滚动窗口毫秒数（86,400,000 ms） */
    private static final long DEFAULT_DAILY_WINDOW_MS = 86_400_000L;

    private final StringRedisTemplate stringRedisTemplate;
    private final DefaultRedisScript<Long> userSlidingWindowScript;

    public RedisLuaRateLimiter(StringRedisTemplate stringRedisTemplate) {
        this.stringRedisTemplate = stringRedisTemplate;
        this.userSlidingWindowScript = new DefaultRedisScript<>();
        this.userSlidingWindowScript.setScriptSource(
                new ResourceScriptSource(new ClassPathResource("lua/user_sliding_window.lua"))
        );
        this.userSlidingWindowScript.setResultType(Long.class);
    }

    /**
     * 使用默认 24 小时日窗口尝试获取用户频控配额。
     *
     * <p>主要处理流程：
     * 1. 直接委托重载方法，传入 DEFAULT_DAILY_WINDOW_MS（24 小时）。
     *
     * @param templateCode 模板编码
     * @param receiver     接收人标识
     * @param rule         模板频控规则
     * @return 频控判定结果（放行 / 短窗口超限 / 24h 日上限超限）
     */
    public UserRateLimitResult tryAcquireUserQuota(String templateCode, String receiver, RateLimitRule rule) {
        return tryAcquireUserQuota(templateCode, receiver, rule, DEFAULT_DAILY_WINDOW_MS);
    }

    /**
     * 执行 Redis ZSet + Lua 原子滑动窗口脚本，校验用户频控并扣减配额。
     *
     * <p>主要处理流程：
     * 1. 参数防御：若 templateCode/receiver 为空，或 rule 为 null / !rule.isEffective()，直接返回 ALLOWED；
     * 2. 组装 Redis Key（USER_KEY_PREFIX + templateCode + ":" + receiver）与脚本 6 个字符串参数：
     *    a. nowMs = System.currentTimeMillis()；
     *    b. windowMs = (rule.getWindowSec() != null && rule.getWindowSec() > 0) ? rule.getWindowSec() * 1000L : 0L；
     *    c. maxCount = (rule.getMaxCount() != null && rule.getMaxCount() > 0) ? rule.getMaxCount() : 0；
     *    d. dailyMax = (rule.getDailyMax() != null && rule.getDailyMax() > 0) ? rule.getDailyMax() : 0；
     *    e. member = nowMs + ":" + UUID.randomUUID()（防同一毫秒并发请求被 ZADD 同值覆盖）；
     *    f. dailyWindowMs（传入值）；
     * 3. 通过 stringRedisTemplate.execute(userSlidingWindowScript, Collections.singletonList(key), ...) 执行 Lua 脚本；
     * 4. 调用 UserRateLimitResult.fromScriptResult(res) 转换返回结果；
     * 5. 若 Redis 异常，打印 warn 日志并按 Fail-Open 策略返回 ALLOWED（避免 Redis 抖动拖垮整个发送主链路）。
     *
     * @param templateCode  模板编码
     * @param receiver      接收人标识
     * @param rule          模板频控规则
     * @param dailyWindowMs 日上限窗口时长（毫秒，测试时可传入短时长验证滑窗过期恢复）
     * @return 频控判定结果
     */
    public UserRateLimitResult tryAcquireUserQuota(String templateCode,
                                                   String receiver,
                                                   RateLimitRule rule,
                                                   long dailyWindowMs) {
        // 1. 空参或未启用任何有效频控阈值时，直接放行
        if (templateCode == null || templateCode.isBlank()
                || receiver == null
                || receiver.isBlank()
                || rule == null
                || !rule.isEffective()) {
            return UserRateLimitResult.ALLOWED;
        }

        // 2. 组装滑动窗口参数与全局唯一成员 ID（nowMs:uuid 防止同一毫秒并发被 ZADD 同值覆盖）
        long nowMs = System.currentTimeMillis();
        long windowMs = (rule.getWindowSec() != null && rule.getWindowSec() > 0)
                ? rule.getWindowSec() * 1000L : 0L;
        int maxCount = (rule.getMaxCount() != null && rule.getMaxCount() > 0)
                ? rule.getMaxCount() : 0;
        int dailyMax = (rule.getDailyMax() != null && rule.getDailyMax() > 0)
                ? rule.getDailyMax() : 0;
        String member = nowMs + ":" + UUID.randomUUID();
        String key = USER_KEY_PREFIX + templateCode + ":" + receiver;

        // 3. 执行单 Key + 单 Lua 原子双阈值脚本，并将返回码映射为强类型枚举
        try {
            Long res = stringRedisTemplate.execute(
                    userSlidingWindowScript,
                    Collections.singletonList(key),
                    String.valueOf(nowMs),
                    String.valueOf(windowMs),
                    String.valueOf(maxCount),
                    String.valueOf(dailyMax),
                    member,
                    String.valueOf(dailyWindowMs)
            );
            return UserRateLimitResult.fromScriptResult(res);
        } catch (Exception e) {
            // 4. Fail-Open 降级：Redis 抖动或宕机时告警放行，避免限流组件拖垮发送主链路
            log.warn("用户频控 Redis 执行异常，按 Fail-Open 放行。key={}, templateCode={}, receiver={}",
                    key, templateCode, receiver, e);
            return UserRateLimitResult.ALLOWED;
        }
    }
}
