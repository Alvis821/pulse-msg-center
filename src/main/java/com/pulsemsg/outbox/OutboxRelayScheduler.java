package com.pulsemsg.outbox;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.pulsemsg.entity.LocalMessage;
import com.pulsemsg.mapper.LocalMessageMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

/**
 * Outbox 本地消息表定时扫表补偿调度器（防丢最后一道防线）。
 *
 * <p>当事务刚提交即发生应用宕机、MQ 瞬时不可用或异步投递队列满被丢弃时，
 * 由本调度器周期性扫描到期的 PENDING 记录重新投递 MQ，保证最终 100% 不丢消息。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OutboxRelayScheduler {

    /** 多实例防并发重复扫表的 Redis 分布式锁 Key */
    private static final String RELAY_LOCK_KEY = "pulse:outbox:relay:lock";

    /** 分布式锁自动过期时间（秒），防调度节点异常宕机死锁 */
    private static final long LOCK_TTL_SECONDS = 10L;

    /** 单轮最多扫描补偿条数，防止积压过大单次扫表撑爆内存或超时 */
    private static final int BATCH_SIZE = 100;

    /** 原子校验锁归属并释放锁的 Lua 脚本 */
    private static final DefaultRedisScript<Long> UNLOCK_SCRIPT = new DefaultRedisScript<>(
            "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end",
            Long.class
    );

    private final LocalMessageMapper localMessageMapper;
    private final OutboxMessageService outboxMessageService;
    private final StringRedisTemplate stringRedisTemplate;

    /**
     * 每 5 秒扫描一批到期的 PENDING 本地消息并补偿投递至 RocketMQ。
     *
     * <p>主要处理流程：
     * 1. 生成唯一 lockValue（UUID），通过 SET NX EX 10 尝试抢占 RELAY_LOCK_KEY 分布式锁；
     *    若未抢到锁（其他实例正在扫表）直接 return 跳过本轮；
     * 2. 在 try 块中查询待补偿列表（精准命中联合索引 idx_status_next_retry(status, next_retry_time)）：
     *    WHERE status = 0 AND next_retry_time <= LocalDateTime.now() ORDER BY next_retry_time ASC LIMIT 100；
     * 3. 若列表为空直接返回；否则遍历逐条调用 outboxMessageService.relaySingle(msg)，统计成功与失败条数并打 info 日志；
     * 4. finally 块中调用 unlockSafely(lockValue) 释放分布式锁。
     */
    @Scheduled(fixedDelay = 5000)
    public void relayPendingMessages() {
        // 1. 抢占 Redis 分布式锁，防止多实例部署时同时扫出同一批 PENDING 记录重复发 MQ
        String lockValue = UUID.randomUUID().toString();
        Boolean locked;
        try {
            locked = stringRedisTemplate.opsForValue()
                    .setIfAbsent(RELAY_LOCK_KEY, lockValue, Duration.ofSeconds(LOCK_TTL_SECONDS));
        } catch (Exception e) {
            log.warn("抢占 Outbox 扫表分布式锁失败，跳过本轮调度: {}", e.getMessage());
            return;
        }
        if (!Boolean.TRUE.equals(locked)) {
            return;
        }

        try {
            // 2. 命中联合索引 idx_status_next_retry(status, next_retry_time) 拉取最多 100 条到期记录
            LocalDateTime now = LocalDateTime.now();
            List<LocalMessage> messages = localMessageMapper.selectList(
                    Wrappers.<LocalMessage>lambdaQuery()
                            .eq(LocalMessage::getStatus, LocalMessage.STATUS_PENDING)
                            .le(LocalMessage::getNextRetryTime, now)
                            .orderByAsc(LocalMessage::getNextRetryTime)
                            .last("LIMIT " + BATCH_SIZE));

            if (messages.isEmpty()) {
                return;
            }

            // 3. 逐条补偿投递，统计本轮结果
            int successCount = 0;
            int failCount = 0;
            for (LocalMessage msg : messages) {
                if (outboxMessageService.relaySingle(msg)) {
                    successCount++;
                } else {
                    failCount++;
                }
            }
            log.info("Outbox 扫表补偿完成: scanned={}, success={}, fail={}", messages.size(), successCount, failCount);
        } finally {
            // 4. 无论成功或异常，均通过 Lua 脚本安全释放属于本次调度的锁
            unlockSafely(lockValue);
        }
    }

    /**
     * 使用 Lua 脚本原子校验并释放扫表分布式锁。
     *
     * @param lockValue 加锁时生成的唯一标识
     */
    private void unlockSafely(String lockValue) {
        if (lockValue == null) {
            return;
        }
        try {
            stringRedisTemplate.execute(UNLOCK_SCRIPT,
                    Collections.singletonList(RELAY_LOCK_KEY), lockValue);
        } catch (Exception e) {
            log.warn("释放 Outbox 扫表分布式锁失败, lockValue={}", lockValue, e);
        }
    }
}
