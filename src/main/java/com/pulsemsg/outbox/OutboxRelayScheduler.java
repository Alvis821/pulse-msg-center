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
import java.util.concurrent.TimeUnit;

/**
 * Outbox 本地消息表定时扫表补偿调度器（防丢补偿防线）。
 *
 * <p>当事务刚提交即发生应用宕机、MQ 瞬时不可用或异步投递队列满被降级时，
 * 由本调度器周期性扫描到期的 PENDING 记录重新投递 MQ（最多 5 次指数退避，超限落 DEAD(2) 并告警转人工介入）。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OutboxRelayScheduler {

    /** 多实例防并发重复扫表的 Redis 分布式锁 Key */
    private static final String RELAY_LOCK_KEY = "pulse:outbox:relay:lock";

    /**
     * 分布式锁自动过期时间（秒）。
     * 单次 syncSend 超时 3s 且含 2 次内部重试（最坏约 9s），叠加 10s 软超时预算最坏约 19s，
     * 设为 30s 预留 11s 余量，大幅降低正常超时引发锁过期的概率（极端长 GC STW 仍靠消费端三层幂等兜底）。
     */
    static final long LOCK_TTL_SECONDS = 30L;

    /** 单轮扫表软超时预算（毫秒），配合 30s 锁 TTL 留足单次最坏投递耗时与安全余量 */
    static final long MAX_ROUND_DURATION_MS = 10_000L;

    /** 单次 SQL 最多拉取条数，防止积压过大单次扫表撑爆 JVM 内存 */
    static final int BATCH_SIZE = 100;

    /** 单轮调度满批时最多连续补偿批次数（10 批 × 100 条 = 1000 条/轮），兼顾积压恢复速度与锁安全 */
    static final int MAX_BATCHES_PER_ROUND = 10;

    /** 原子校验锁归属并释放锁的 Lua 脚本 */
    private static final DefaultRedisScript<Long> UNLOCK_SCRIPT = new DefaultRedisScript<>(
            "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end",
            Long.class
    );

    private final LocalMessageMapper localMessageMapper;
    private final OutboxMessageService outboxMessageService;
    private final StringRedisTemplate stringRedisTemplate;

    /**
     * 每 1 秒调度一次：抢占分布式锁后按批连续扫描并补偿到期的 PENDING 本地消息。
     *
     * <p>主要处理流程：
     * 1. 生成唯一 lockValue（UUID），通过 SET NX EX 30 尝试抢占 RELAY_LOCK_KEY 分布式锁；未抢到则直接跳过；
     * 2. 在 10 秒软超时预算与最多 10 批上限内循环拉取到期 PENDING 记录（命中联合索引 idx_status_next_retry，每次 LIMIT 100）；
     * 3. 逐条调用 outboxMessageService.relaySingle(msg) 补偿投递；若单批全部失败说明 MQ 不可用，立即退出循环避免空转施压；
     * 4. 若本批不足 100 条说明到期积压已清空则提前结束，打印本轮汇总日志；
     * 5. finally 块中通过 Lua 脚本安全释放分布式锁。
     */
    @Scheduled(fixedDelay = 1000)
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
            long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(MAX_ROUND_DURATION_MS);
            int totalScanned = 0;
            int totalSuccess = 0;
            int totalFail = 0;
            int batches = 0;

            // 2. 在时间预算与批次上限内连续排空积压，避免单轮只捞 100 条导致积压恢复过慢
            while (batches < MAX_BATCHES_PER_ROUND && System.nanoTime() < deadlineNanos) {
                LocalDateTime now = LocalDateTime.now();
                List<LocalMessage> messages = localMessageMapper.selectList(
                        Wrappers.<LocalMessage>lambdaQuery()
                                .eq(LocalMessage::getStatus, LocalMessage.STATUS_PENDING)
                                .le(LocalMessage::getNextRetryTime, now)
                                .orderByAsc(LocalMessage::getNextRetryTime)
                                .last("LIMIT " + BATCH_SIZE));

                if (messages.isEmpty()) {
                    break;
                }

                batches++;
                int batchSuccess = 0;
                int batchFail = 0;
                for (LocalMessage msg : messages) {
                    if (System.nanoTime() >= deadlineNanos) {
                        log.warn("Outbox 扫表补偿接近锁时间预算上限，提前结束本轮等待下次调度: batches={}, scanned={}",
                                batches, totalScanned);
                        break;
                    }
                    totalScanned++;
                    if (outboxMessageService.relaySingle(msg)) {
                        batchSuccess++;
                        totalSuccess++;
                    } else {
                        batchFail++;
                        totalFail++;
                    }
                }

                // 本批全败（如 Broker 宕机）时立即退避，防止在死链路上连扫多批打满锁超时
                if (batchSuccess == 0 && batchFail > 0) {
                    log.warn("Outbox 扫表本批投递全部失败（疑似 Broker 异常），提前终止本轮连扫: fail={}", batchFail);
                    break;
                }
                if (messages.size() < BATCH_SIZE) {
                    break;
                }
            }

            if (totalScanned > 0) {
                log.info("Outbox 扫表补偿完成: batches={}, scanned={}, success={}, fail={}",
                        batches, totalScanned, totalSuccess, totalFail);
            }
        } finally {
            // 3. 无论成功或异常，均通过 Lua 脚本安全释放属于本次调度的锁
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
