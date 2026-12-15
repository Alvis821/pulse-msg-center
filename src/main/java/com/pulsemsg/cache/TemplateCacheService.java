package com.pulsemsg.cache;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.stats.CacheStats;
import com.pulsemsg.common.BizException;
import com.pulsemsg.entity.MsgTemplate;
import com.pulsemsg.mapper.MsgTemplateMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

/**
 * 消息模板多级缓存服务（Caffeine L1 + Redis L2 + MySQL 回源）。
 *
 * <p>核心防护机制：
 * 1. 防穿透：DB 查不到时在 L1 存 Optional.empty()、在 L2 存 "__NULL__" 哨兵（短 TTL 2 分钟）；
 * 2. 防击穿：缓存未命中回源 DB 时，通过 Redis SET NX EX 互斥锁 + 双重检查（DCL）防止热点模板并发打垮 MySQL；
 * 3. 防雪崩：L2 正常缓存设置 30 分钟基础 TTL + 0~5 分钟随机偏移，避免大批模板同时过期；
 * 4. 双写一致性：配合 TemplateServiceImpl 采用 Cache-Aside（先更新/删除/创建 DB，再调用 evict 删除缓存）。
 *
 * <p>内部返回值三态约定（用于区分“未命中”与“空值命中”）：
 * null = 当前层未命中；Optional.empty() = 命中空值标记（确认 DB 不存在）；Optional.of(tpl) = 命中真实模板。
 */
@Slf4j
@Service
@RequiredArgsConstructor
@SuppressWarnings("OptionalAssignedToNull")
public class TemplateCacheService {

    /** L2 缓存 Key 前缀：pulse:tpl:{templateCode} */
    private static final String KEY_PREFIX = "pulse:tpl:";

    /** 防击穿分布式互斥锁 Key 前缀：pulse:tpl:lock:{templateCode} */
    private static final String LOCK_KEY_PREFIX = "pulse:tpl:lock:";

    /** Redis 缓存空值哨兵，防缓存穿透 */
    private static final String NULL_SENTINEL = "__NULL__";

    /** L2 正常数据基础过期时间：30 分钟 */
    private static final long L2_BASE_TTL_MINUTES = 30L;

    /** L2 过期时间随机抖动上限：300 秒（5 分钟），防缓存雪崩 */
    private static final long L2_RANDOM_TTL_SECONDS = 300L;

    /** L2 空值占位过期时间：2 分钟 */
    private static final long NULL_TTL_MINUTES = 2L;

    /** 分布式重建锁过期时间：5 秒（防持有锁节点宕机导致死锁） */
    private static final long LOCK_TTL_SECONDS = 5L;

    /** 抢锁失败后的最大重试次数与单次休眠毫秒数 */
    private static final int MAX_LOCK_RETRY = 3;
    private static final long LOCK_RETRY_SLEEP_MS = 50L;

    /** 原子校验并释放分布式锁的 Lua 脚本（防误删他人持有的锁） */
    private static final DefaultRedisScript<Long> UNLOCK_SCRIPT = new DefaultRedisScript<>(
            "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end",
            Long.class
    );

    private final Cache<String, Optional<MsgTemplate>> templateLocalCache;
    private final StringRedisTemplate stringRedisTemplate;
    private final MsgTemplateMapper msgTemplateMapper;
    private final ObjectMapper objectMapper;

    /**
     * 按模板编码从多级缓存查询模板（L1 Caffeine -> L2 Redis -> 互斥锁回源 MySQL）。
     *
     * <p>主要处理流程：
     * 1. 先查 L1（templateLocalCache.getIfPresent），非 null 说明命中 L1，直接按 Optional 拆箱返回或抛 404；
     * 2. L1 未命中则调用 getFromRedis 查 L2，非 null 说明命中 L2，回填 L1 后返回或抛 404；
     * 3. L1、L2 均未命中则调用 loadFromDbWithLock 走互斥锁安全回源 MySQL；
     * 4. 若最终结果为 Optional.empty()，抛出 BizException(404, "模板不存在: " + templateCode)。
     *
     * @param templateCode 业务唯一模板编码
     * @return 查询到的消息模板实体
     * @throws BizException 模板不存在时抛出 404 业务异常
     */
    public MsgTemplate getByCode(String templateCode) {
        String normalizedCode = normalizeCode(templateCode);
        if (normalizedCode.isEmpty()) {
            throw new BizException(404, "模板不存在: " + templateCode);
        }
        // 1. 查 L1 Caffeine（非 null 即命中：真模板直接返回，Optional.empty 直接抛 404）
        Optional<MsgTemplate> l1 = templateLocalCache.getIfPresent(normalizedCode);
        if (l1 != null) {
            return l1.orElseThrow(() -> new BizException(404, "模板不存在: " + normalizedCode));
        }
        // 2. 查 L2 Redis（命中后回填 L1）
        Optional<MsgTemplate> l2 = getFromRedis(normalizedCode);
        if (l2 != null) {
            templateLocalCache.put(normalizedCode, l2);
            return l2.orElseThrow(() -> new BizException(404, "模板不存在: " + normalizedCode));
        }
        // 3. L1/L2 都未命中，互斥锁回源 MySQL
        Optional<MsgTemplate> result = loadFromDbWithLock(normalizedCode);
        return result.orElseThrow(() -> new BizException(404, "模板不存在: " + normalizedCode));
    }

    /**
     * 失效指定模板的多级缓存（供 create / update / delete 后调用）。
     *
     * <p>主要处理流程：
     * 1. 统一归一化编码为大写（与 MySQL utf8mb4_0900_ai_ci 大小写不敏感对齐，防止大小写混传造成缓存键分裂）；
     * 2. 删除 Redis L2 缓存键（KEY_PREFIX + normalizedCode）；
     * 3. 失效 Caffeine L1 本地缓存（templateLocalCache.invalidate(normalizedCode)）。
     *
     * <p>注意：create 成功后也需要调用本方法，防止此前有人查过该编码种下了 2 分钟空值缓存，
     * 导致刚创建好的模板短时间内仍读到 404。
     *
     * @param templateCode 待失效缓存的模板编码
     */
    public void evict(String templateCode) {
        // 1. 归一化编码并做空参保护，防止大小写分裂或拼出无效 Redis Key
        String normalizedCode = normalizeCode(templateCode);
        if (normalizedCode.isEmpty()) {
            return;
        }
        // 2. 先删 Redis L2（防先删 L1 后读请求把 L2 旧数据回填回 L1），失败仅告警不阻断 L1 清理
        try {
            stringRedisTemplate.delete(KEY_PREFIX + normalizedCode);
        } catch (Exception e) {
            log.warn("Delete template cache failed, templateCode={}", normalizedCode, e);
        }
        // 3. 再失效本地 Caffeine L1 缓存
        templateLocalCache.invalidate(normalizedCode);
        log.debug("Evicted template cache: templateCode={}", normalizedCode);
    }

    /**
     * 将模板编码归一化为去空白后的大写形式，避免 MySQL 大小写不敏感匹配与 Redis/Caffeine 大小写敏感键不一致。
     *
     * @param templateCode 原始模板编码
     * @return 归一化后的大写模板编码，为空白时返回空串
     */
    private String normalizeCode(String templateCode) {
        if (templateCode == null || templateCode.isBlank()) {
            return "";
        }
        return templateCode.trim().toUpperCase(Locale.ROOT);
    }

    /**
     * 获取本地 L1 缓存的实时统计信息（用于验收与监控观测）。
     *
     * <p>主要处理流程：
     * 1. 通过 templateLocalCache.stats() 获取 CacheStats；
     * 2. 用 LinkedHashMap 组装 hitCount、missCount、hitRate、evictionCount、estimatedSize 并返回。
     *
     * @return L1 缓存统计指标 Map
     */
    public Map<String, Object> getLocalCacheStats() {
        // 1. 读取 Caffeine 统计快照与当前估算条目数
        CacheStats stats = templateLocalCache.stats();
        long estimatedSize = templateLocalCache.estimatedSize();

        // 2. 按固定字段顺序组装返回，便于监控与压测观察 L1 命中率
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("hitCount", stats.hitCount());
        data.put("missCount", stats.missCount());
        data.put("hitRate", stats.hitRate());
        data.put("evictionCount", stats.evictionCount());
        data.put("estimatedSize", estimatedSize);
        return data;
    }

    /**
     * 从 Redis L2 读取并反序列化模板缓存。
     *
     * <p>主要处理流程：
     * 1. 使用 stringRedisTemplate.opsForValue().get(KEY_PREFIX + templateCode) 读取 JSON 字符串；
     * 2. 若返回 null，说明 L2 未命中，直接返回 null；
     * 3. 若等于 NULL_SENTINEL（"__NULL__"），说明命中空值防穿透标记，返回 Optional.empty()；
     * 4. 否则用 objectMapper.readValue(..., MsgTemplate.class) 反序列化并返回 Optional.of(tpl)；
     * 5. 若反序列化报 JsonProcessingException（脏数据），打印 warn 日志、删除该 Redis 键并返回 null 触发回源重建。
     *
     * @param templateCode 模板编码
     * @return null 表示未命中；Optional.empty() 表示空值命中；Optional.of(tpl) 表示命中真实模板
     */
    private Optional<MsgTemplate> getFromRedis(String templateCode) {
        String redisKey = KEY_PREFIX + templateCode;
        try {
            // 1. 从 Redis 读取 JSON 字符串
            String json = stringRedisTemplate.opsForValue().get(redisKey);
            // 2. 键不存在：返回 null 表示 L2 未命中，由上层走互斥锁回源 DB
            if (json == null) {
                return null;
            }
            // 3. 命中空值防穿透哨兵：返回 Optional.empty()，阻断穿透直接抛 404
            if (NULL_SENTINEL.equals(json)) {
                return Optional.empty();
            }
            // 4. 正常 JSON 反序列化为模板实体
            return Optional.of(objectMapper.readValue(json, MsgTemplate.class));
        } catch (JsonProcessingException e) {
            // 5. 缓存内容损坏时主动清理脏 Key，返回 null 触发重新回源重建
            log.warn("Deserialize template cache failed, evicting dirty key={}", redisKey, e);
            stringRedisTemplate.delete(redisKey);
            return null;
        } catch (Exception e) {
            // 6. Redis 异常时降级返回 null，保障核心查询可继续回源 MySQL
            log.warn("Read template from Redis failed, fallback to DB, key={}", redisKey, e);
            return null;
        }
    }

    /**
     * 使用 Redis 分布式互斥锁（SET NX EX）回源查询 MySQL 并重建缓存（防缓存击穿）。
     *
     * <p>主要处理流程：
     * 1. 构造锁键 lockKey（LOCK_KEY_PREFIX + templateCode）与唯一锁值 lockValue（UUID）；
     * 2. 在最多 MAX_LOCK_RETRY 次循环内尝试抢锁：setIfAbsent(lockKey, lockValue, Duration.ofSeconds(LOCK_TTL_SECONDS))；
     * 3. 抢锁成功分支（务必用 try-finally 保证解锁）：
     *    a. 双重检查（DCL）：先再调用一次 getFromRedis，若已由前一个释放锁的线程重建好，回填 L1 后直接返回；
     *    b. 查 MySQL（msgTemplateMapper.selectOne 按 templateCode 查询）；
     *    c. 调用 writeToCaches(templateCode, dbTemplate) 同时写入 L2 和 L1；
     *    d. finally 中调用 unlockSafely(lockKey, lockValue) 释放锁，返回 Optional.ofNullable(dbTemplate)；
     * 4. 抢锁失败分支：休眠 LOCK_RETRY_SLEEP_MS 毫秒（捕获 InterruptedException 需恢复中断标志），
     *    醒来后再查一次 getFromRedis，若命中则回填 L1 并返回；
     * 5. 若重试耗尽或 Redis 异常，兜底直接查一次 MySQL（保证可用性）并写入缓存后返回。
     *
     * @param templateCode 模板编码
     * @return Optional.of(tpl) 或 Optional.empty()（永不返回 null）
     */
    private Optional<MsgTemplate> loadFromDbWithLock(String templateCode) {
        // 1. 生成分布式锁 Key 与本次抢锁专属 UUID（释放锁时用于校验归属）
        String lockKey = LOCK_KEY_PREFIX + templateCode;
        String lockValue = UUID.randomUUID().toString();

        for (int i = 0; i < MAX_LOCK_RETRY; i++) {
            // 2. 尝试通过 SET NX EX 抢占重建锁；若 Redis 异常则跳出循环走直查 DB 降级
            Boolean locked;
            try {
                locked = stringRedisTemplate.opsForValue()
                        .setIfAbsent(lockKey, lockValue, Duration.ofSeconds(LOCK_TTL_SECONDS));
            } catch (Exception e) {
                log.warn("Acquire template lock failed, fallback to DB, lockKey={}", lockKey, e);
                break;
            }

            if (Boolean.TRUE.equals(locked)) {
                try {
                    // 3.a 双重检查（DCL）：若前一个刚释放锁的线程已写好 L2，直接回填 L1 返回
                    Optional<MsgTemplate> cached = getFromRedis(templateCode);
                    if (cached != null) {
                        templateLocalCache.put(templateCode, cached);
                        return cached;
                    }

                    // 3.b 确认缓存仍为空，走唯一索引 uk_template_code 回源查 MySQL
                    MsgTemplate dbTemplate = msgTemplateMapper.selectOne(
                            Wrappers.<MsgTemplate>lambdaQuery()
                                    .eq(MsgTemplate::getTemplateCode, templateCode)
                    );

                    // 3.c 统一回填 L2 与 L1（内部处理空值哨兵防穿透 + 随机 TTL 防雪崩）
                    writeToCaches(templateCode, dbTemplate);

                    // 3.d 返回查询结果（解锁由 finally 兜底执行）
                    return Optional.ofNullable(dbTemplate);
                } finally {
                    unlockSafely(lockKey, lockValue);
                }
            }

            // 4. 没抢到锁：短暂休眠等待持锁线程完成重建，恢复中断标志防吞中断信号
            try {
                Thread.sleep(LOCK_RETRY_SLEEP_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }

            // 醒来后再查一次 L2，命中即直接回填 L1 返回，避免下一轮继续争锁
            Optional<MsgTemplate> cached = getFromRedis(templateCode);
            if (cached != null) {
                templateLocalCache.put(templateCode, cached);
                return cached;
            }
        }

        // 5. 重试耗尽或 Redis 不可用：兜底直查 MySQL 并回填缓存，优先保障读接口可用性
        MsgTemplate dbTemplate = msgTemplateMapper.selectOne(
                Wrappers.<MsgTemplate>lambdaQuery()
                        .eq(MsgTemplate::getTemplateCode, templateCode)
        );
        writeToCaches(templateCode, dbTemplate);
        return Optional.ofNullable(dbTemplate);
    }

    /**
     * 将 MySQL 查询结果统一回填至 Redis L2 与 Caffeine L1。
     *
     * <p>主要处理流程：
     * 1. 若 template == null（防穿透）：
     *    a. Redis 写入 NULL_SENTINEL，TTL 设为 NULL_TTL_MINUTES（2 分钟）；
     *    b. L1 写入 Optional.empty()；
     * 2. 若 template != null（防雪崩）：
     *    a. 用 objectMapper.writeValueAsString(template) 序列化为 JSON；
     *    b. 计算随机 TTL：Duration.ofMinutes(L2_BASE_TTL_MINUTES).plusSeconds(ThreadLocalRandom.current().nextLong(L2_RANDOM_TTL_SECONDS))；
     *    c. Redis 写入 JSON 及随机 TTL，L1 写入 Optional.of(template)。
     *
     * @param templateCode 模板编码
     * @param template     MySQL 查出的模板实体（不存在时为 null）
     */
    private void writeToCaches(String templateCode, MsgTemplate template) {
        String redisKey = KEY_PREFIX + templateCode;
        // 1. 先写入 Redis L2（写入异常仅告警降级，不影响返回 DB 查询结果）
        try {
            if (template == null) {
                // 不存在的模板写入短 TTL 空值哨兵，防缓存穿透
                stringRedisTemplate.opsForValue().set(redisKey, NULL_SENTINEL, Duration.ofMinutes(NULL_TTL_MINUTES));
            } else {
                // 正常模板使用 30min + 0~5min 随机 TTL，打散过期时间防缓存雪崩
                String json = objectMapper.writeValueAsString(template);
                Duration randomTtl = Duration.ofMinutes(L2_BASE_TTL_MINUTES)
                        .plusSeconds(ThreadLocalRandom.current().nextLong(L2_RANDOM_TTL_SECONDS));
                stringRedisTemplate.opsForValue().set(redisKey, json, randomTtl);
            }
        } catch (Exception e) {
            log.warn("Write template to Redis failed, templateCode={}", templateCode, e);
        }
        // 2. 无论 Redis 是否成功，均回填本地 L1（null 自动转为 Optional.empty()）
        templateLocalCache.put(templateCode, Optional.ofNullable(template));
    }

    /**
     * 使用 Lua 脚本原子校验锁归属并释放分布式锁。
     *
     * <p>主要处理流程：
     * 1. 调用 stringRedisTemplate.execute(UNLOCK_SCRIPT, Collections.singletonList(lockKey), lockValue)；
     * 2. 只有当 Redis 中存储的值等于当前线程的 lockValue 时才删除锁，避免锁超时后误删其他线程刚加的新锁。
     *
     * @param lockKey   分布式锁 Key
     * @param lockValue 当前线程加锁时生成的唯一标识
     */
    private void unlockSafely(String lockKey, String lockValue) {
        // 1. 参数判空保护
        if (lockValue == null || lockKey == null) {
            return;
        }
        // 2. 执行 Lua 脚本原子校验并删锁；异常仅告警，防止 finally 吞掉主流程返回值
        try {
            stringRedisTemplate.execute(UNLOCK_SCRIPT, Collections.singletonList(lockKey), lockValue);
        } catch (Exception e) {
            log.warn("Release template lock failed, lockKey={}", lockKey, e);
        }
    }
}
