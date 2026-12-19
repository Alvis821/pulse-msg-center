package com.pulsemsg.ratelimit;

import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scripting.support.ResourceScriptSource;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import java.util.Collections;
import java.util.UUID;

/**
 * Redis + Lua 原子限流与频控执行器。
 *
 * <p>封装两类原子限流能力：基于 ZSet 的用户防骚扰双阈值滑动窗口频控（user_sliding_window.lua，支持写库回滚 ZREM 配额回补）
 * 与基于单 Key Hash 的下游渠道令牌桶限流（channel_token_bucket.lua，保护第三方网关稳态吞吐）。
 */
@Slf4j
@Component
public class RedisLuaRateLimiter {

    /** 用户滑动窗口频控 Key 前缀：pulse:rl:user:{templateCode}:{receiver} */
    private static final String USER_KEY_PREFIX = "pulse:rl:user:";

    /** 下游渠道令牌桶 Key 前缀：pulse:rl:channel:{channelTag} */
    private static final String CHANNEL_KEY_PREFIX = "pulse:rl:channel:";

    /** 默认 24 小时滚动窗口毫秒数（86,400,000 ms） */
    private static final long DEFAULT_DAILY_WINDOW_MS = 86_400_000L;

    /** 下游令牌桶默认空闲过期时长（60 秒） */
    private static final long DEFAULT_CHANNEL_TTL_MS = 60_000L;

    private final StringRedisTemplate stringRedisTemplate;
    private final DefaultRedisScript<Long> userSlidingWindowScript;
    private final DefaultRedisScript<Long> channelTokenBucketScript;

    public RedisLuaRateLimiter(StringRedisTemplate stringRedisTemplate) {
        this.stringRedisTemplate = stringRedisTemplate;
        this.userSlidingWindowScript = new DefaultRedisScript<>();
        this.userSlidingWindowScript.setScriptSource(
                new ResourceScriptSource(new ClassPathResource("lua/user_sliding_window.lua"))
        );
        this.userSlidingWindowScript.setResultType(Long.class);

        this.channelTokenBucketScript = new DefaultRedisScript<>();
        this.channelTokenBucketScript.setScriptSource(
                new ResourceScriptSource(new ClassPathResource("lua/channel_token_bucket.lua"))
        );
        this.channelTokenBucketScript.setResultType(Long.class);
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
        return tryAcquireUserQuota(templateCode, receiver, rule, DEFAULT_DAILY_WINDOW_MS, null);
    }

    /**
     * 使用指定唯一成员 ID 与默认 24 小时日窗口获取用户频控配额（便于 DB 事务回滚时按 member 精准回补 ZREM）。
     *
     * @param templateCode 模板编码
     * @param receiver     接收人标识
     * @param rule         模板频控规则
     * @param customMember 调用方预生成的唯一 ZSet 成员 ID
     * @return 频控判定结果
     */
    public UserRateLimitResult tryAcquireUserQuota(String templateCode,
                                                   String receiver,
                                                   RateLimitRule rule,
                                                   String customMember) {
        return tryAcquireUserQuota(templateCode, receiver, rule, DEFAULT_DAILY_WINDOW_MS, customMember);
    }

    /**
     * 执行 Redis ZSet + Lua 原子滑动窗口脚本，校验用户频控并扣减配额。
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
        return tryAcquireUserQuota(templateCode, receiver, rule, dailyWindowMs, null);
    }

    /**
     * 执行 Redis ZSet + Lua 原子滑动窗口脚本，校验用户频控并扣减配额。
     *
     * <p>主要处理流程：
     * 1. 参数防御：若 templateCode/receiver 为空，或 rule 为 null / !rule.isEffective()，直接返回 ALLOWED；
     * 2. 组装 Redis Key（USER_KEY_PREFIX + templateCode + ":" + receiver）与脚本 6 个字符串参数；
     * 3. 优先采用 customMember，为空时生成 nowMs + ":" + UUID（防同毫秒并发覆盖）；
     * 4. 通过 stringRedisTemplate.execute 执行 Lua 脚本并映射为强类型枚举；
     * 5. 若 Redis 异常，打印 warn 日志并按 Fail-Open 策略返回 ALLOWED。
     *
     * @param templateCode  模板编码
     * @param receiver      接收人标识
     * @param rule          模板频控规则
     * @param dailyWindowMs 日上限窗口时长（毫秒）
     * @param customMember  可选唯一 ZSet 成员 ID（为空自动生成）
     * @return 频控判定结果
     */
    public UserRateLimitResult tryAcquireUserQuota(String templateCode,
                                                   String receiver,
                                                   RateLimitRule rule,
                                                   long dailyWindowMs,
                                                   String customMember) {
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
        String member = StringUtils.hasText(customMember) ? customMember : (nowMs + ":" + UUID.randomUUID());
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

    /**
     * 当数据库事务回滚（如唯一键冲突或持久化异常）时，按唯一 member 尽力回补之前扣减的 Redis 滑动窗口配额。
     *
     * <p>采用 best-effort 补偿：异常仅打 warn 日志，绝不掩盖外层真实业务/数据库异常。
     *
     * @param templateCode 模板编码
     * @param receiver     接收人标识
     * @param member       扣减配额时写入 ZSet 的唯一成员 ID
     */
    public void releaseUserQuota(String templateCode, String receiver, String member) {
        if (!StringUtils.hasText(templateCode)
                || !StringUtils.hasText(receiver)
                || !StringUtils.hasText(member)) {
            return;
        }
        String key = USER_KEY_PREFIX + templateCode + ":" + receiver;
        try {
            stringRedisTemplate.opsForZSet().remove(key, member);
        } catch (Exception e) {
            log.warn("回补用户频控配额 ZREM 异常（忽略不覆盖主异常）, key={}, member={}, err={}",
                    key, member, e.getMessage());
        }
    }

    /**
     * 使用默认扣减 1 个令牌与 60s 过期时间，尝试获取下游渠道令牌桶配额。
     *
     * @param channelTag 渠道标识（SMS / EMAIL / WEBHOOK）
     * @param capacity   桶最大容量
     * @param refillRate 每秒匀速补充令牌数（QPS）
     * @return 获取成功返回 true，被限流返回 false
     */
    public boolean tryAcquireChannelToken(String channelTag, int capacity, double refillRate) {
        return tryAcquireChannelToken(channelTag, capacity, refillRate, 1, DEFAULT_CHANNEL_TTL_MS);
    }

    /**
     * 执行 Redis + Lua 下游渠道令牌桶原子限流脚本，保护第三方渠道不被突发流量打爆。
     *
     * <p>主要处理流程：
     * 1. 参数防御：若 channelTag 为空，或 capacity <= 0 / refillRate <= 0 / requested <= 0，直接返回 true（不限流）；
     * 2. 组装 Key（CHANNEL_KEY_PREFIX + channelTag.trim().toUpperCase()）与 5 个字符串入参：
     *    capacity、refillRate、System.currentTimeMillis()、requested、ttlMs；
     * 3. 调用 stringRedisTemplate.execute(channelTokenBucketScript, Collections.singletonList(key), ...)；
     * 4. 返回 Long.valueOf(1L).equals(res)；
     * 5. 若 Redis 异常，打印 warn 日志并按 Fail-Open 放行返回 true（防止限流组件异常阻断全部下游触达）。
     *
     * @param channelTag 渠道标识（SMS / EMAIL / WEBHOOK）
     * @param capacity   桶最大容量
     * @param refillRate 每秒匀速补充令牌数
     * @param requested  本次消耗令牌数
     * @param ttlMs      Key 空闲过期时长（毫秒）
     * @return 拿到令牌返回 true，触发限流返回 false
     */
    public boolean tryAcquireChannelToken(String channelTag,
                                          int capacity,
                                          double refillRate,
                                          int requested,
                                          long ttlMs) {
        return tryAcquireChannelTokenAt(channelTag, capacity, refillRate, requested, ttlMs, System.currentTimeMillis());
    }

    /**
     * 指定时间戳执行下游渠道令牌桶脚本（供生产方法委托及单测确定性验证时钟回拨场景）。
     *
     * @param channelTag 渠道标识
     * @param capacity   桶最大容量
     * @param refillRate 每秒补充速率
     * @param requested  本次申请令牌数
     * @param ttlMs      空闲过期时长（毫秒）
     * @param nowMs      当前毫秒时间戳
     * @return 拿到令牌返回 true，触发限流返回 false
     */
    boolean tryAcquireChannelTokenAt(String channelTag,
                                     int capacity,
                                     double refillRate,
                                     int requested,
                                     long ttlMs,
                                     long nowMs) {
        if (!StringUtils.hasText(channelTag)
                || capacity <= 0
                || refillRate <= 0
                || requested <= 0) return true;
        String key = CHANNEL_KEY_PREFIX + channelTag.trim().toUpperCase();
        String[] args = new String[]{
                String.valueOf(capacity),
                String.valueOf(refillRate),
                String.valueOf(nowMs),
                String.valueOf(requested),
                String.valueOf(ttlMs)
        };
        try {
            Long res = stringRedisTemplate.execute(
                    channelTokenBucketScript,
                    Collections.singletonList(key),
                    (Object[]) args);

            return Long.valueOf(1L).equals(res);
        } catch (Exception e) {
            log.warn("tryAcquireChannelToken failed, fail-open. channelTag={}, capacity={}, refillRate={}, requested={}, ttlMs={}",
                    channelTag, capacity, refillRate, requested, ttlMs, e);
            return true;
        }
    }
}
