package com.pulsemsg.mq;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.Collections;
import java.util.UUID;

/**
 * RocketMQ 消费端三层防重幂等守卫（Redis 完成态 + 短 TTL 并发防重锁 + Lua 原子解锁）。
 *
 * <p>配合 MessageConsumeDispatcher 的 MySQL 查库二次确认与状态机乐观锁（WHERE status=0），
 * 组成“绝不重复发短信、绝不假成功吞消息”的三层消费幂等闭环。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class ConsumeIdempotencyGuard {

    /** 消费完成态缓存 Key 前缀：pulse:msg:done:{bizMsgId} */
    private static final String DONE_KEY_PREFIX = "pulse:msg:done:";

    /** 并发消费短锁 Key 前缀：pulse:msg:lock:{bizMsgId} */
    private static final String LOCK_KEY_PREFIX = "pulse:msg:lock:";

    /** 完成态缓存默认保留时长（24 小时） */
    private static final Duration DONE_TTL = Duration.ofHours(24);

    /** 并发防重短锁默认过期时长（30 秒，大于下游调用超时且防宕机死锁） */
    private static final Duration LOCK_TTL = Duration.ofSeconds(30);

    /** Redis 故障时的降级锁令牌：表示走 DB 第三层兜底，解锁时跳过 Redis Lua */
    public static final String DEGRADED_LOCK_TOKEN = "__REDIS_DEGRADED__";

    /** 原子比对锁归属并删除锁的 Lua 脚本（防超时/GC 停顿误删他人新锁） */
    private static final DefaultRedisScript<Long> UNLOCK_SCRIPT = new DefaultRedisScript<>(
            "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end",
            Long.class
    );

    private final StringRedisTemplate stringRedisTemplate;

    /**
     * 第 1 层幂等快判：检查该 bizMsgId 是否已在 Redis 完成态缓存中。
     *
     * <p>主要处理流程：
     * 1. 若 !StringUtils.hasText(bizMsgId)，直接返回 false；
     * 2. 调用 stringRedisTemplate.hasKey(DONE_KEY_PREFIX + bizMsgId)；
     * 3. 若 Redis 异常，打印 warn 日志并按降级策略返回 false（继续进入下层 DB 校验，绝不把未发消息误判为已发送）。
     *
     * @param bizMsgId 全局业务唯一消息 ID
     * @return 已确认发送成功返回 true，否则返回 false
     */
    public boolean isDone(String bizMsgId) {
        if (!StringUtils.hasText(bizMsgId)) {
            return false;
        }
        try {
            return Boolean.TRUE.equals(stringRedisTemplate.hasKey(DONE_KEY_PREFIX + bizMsgId));
        } catch (Exception e) {
            log.warn("检查消费完成态 Redis 异常，降级走 DB 校验，bizMsgId={}, err={}", bizMsgId, e.getMessage());
            return false;
        }
    }

    /**
     * 将已发送成功的 bizMsgId 写入 Redis 完成态缓存（TTL 24h），拦截后续重复投递。
     *
     * <p>主要处理流程：
     * 1. 若 !StringUtils.hasText(bizMsgId)，直接返回；
     * 2. 调用 stringRedisTemplate.opsForValue().set(DONE_KEY_PREFIX + bizMsgId, "1", DONE_TTL)；
     * 3. 包裹 try-catch，Redis 异常时仅打 warn 日志（MySQL 状态已落成 SUCCESS，后续仍可由 DB 兜底防重）。
     *
     * @param bizMsgId 全局业务唯一消息 ID
     */
    public void markDone(String bizMsgId) {
        if (!StringUtils.hasText(bizMsgId)) {
            return;
        }
        try {
            stringRedisTemplate.opsForValue().set(DONE_KEY_PREFIX + bizMsgId, "1", DONE_TTL);
        } catch (Exception e) {
            log.warn("写入消费完成态缓存 Redis 异常，忽略不阻断主流程，bizMsgId={}, err={}", bizMsgId, e.getMessage());
        }
    }

    /**
     * 第 2 层并发防重：尝试获取单条消息的短 TTL 分布式锁（SET NX EX 30）。
     *
     * <p>返回值三态语义（极其关键，严禁混淆）：
     * 1. 返回真实 UUID 字符串：抢锁成功，允许继续查库与发送，finally 中必须用该 token 调 unlockSafely；
     * 2. 返回 null：说明另一条重复消息正在并发消费中，上层绝不能 return 成功，必须抛异常让 RocketMQ RECONSUME_LATER 稍后重试；
     * 3. 返回 DEGRADED_LOCK_TOKEN：Redis 发生异常，告警后降级放行到第 3 层 MySQL 状态机兜底，保证 Redis 闪断不阻断发消息。
     *
     * @param bizMsgId 全局业务唯一消息 ID
     * @return 抢锁成功返回 UUID token；锁被他人占用返回 null；Redis 故障降级返回 DEGRADED_LOCK_TOKEN
     */
    public String tryLock(String bizMsgId) {
        if (!StringUtils.hasText(bizMsgId)) {
            throw new IllegalArgumentException("bizMsgId 不能为空");
            }
        String unlockToken = UUID.randomUUID().toString();
        String lockKey = LOCK_KEY_PREFIX + bizMsgId;
        try {
            Boolean locked = stringRedisTemplate.opsForValue().setIfAbsent(lockKey, unlockToken, LOCK_TTL);
            if (Boolean.TRUE.equals(locked)) return unlockToken;
            return null;
        } catch (Exception e) {
            log.warn("tryLock failed, degrade to DEGRADED_LOCK_TOKEN, bizMsgId={}", bizMsgId, e);
            return DEGRADED_LOCK_TOKEN;
        }
    }

    /**
     * 在 finally 中使用 Lua 脚本原子校验并释放并发防重锁。
     *
     * <p>主要处理流程：
     * 1. 若 !StringUtils.hasText(bizMsgId) 或 !StringUtils.hasText(lockToken) 或 DEGRADED_LOCK_TOKEN.equals(lockToken)，直接返回；
     * 2. 在 try-catch 中执行 stringRedisTemplate.execute(UNLOCK_SCRIPT, Collections.singletonList(LOCK_KEY_PREFIX + bizMsgId), lockToken)；
     * 3. 捕获异常仅打 warn 日志（绝不能在 finally 中抛出异常覆盖 try 块的业务结果或重试异常）。
     *
     * @param bizMsgId  全局业务唯一消息 ID
     * @param lockToken tryLock 返回的锁归属令牌
     */
    public void unlockSafely(String bizMsgId, String lockToken) {
        if (!StringUtils.hasText(bizMsgId)
                || !StringUtils.hasText(lockToken)
                || DEGRADED_LOCK_TOKEN.equals(lockToken)) {
            return;
        }
        try {
            stringRedisTemplate.execute(UNLOCK_SCRIPT, Collections.singletonList(LOCK_KEY_PREFIX + bizMsgId), lockToken);
        } catch (Exception e) {
            log.warn("释放消费防重锁 Redis 异常，bizMsgId={}, err={}", bizMsgId, e.getMessage());
        }
    }
}
