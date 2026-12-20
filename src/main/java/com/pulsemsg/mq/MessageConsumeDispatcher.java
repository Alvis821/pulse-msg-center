package com.pulsemsg.mq;

import com.baomidou.mybatisplus.core.conditions.update.LambdaUpdateWrapper;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.pulsemsg.channel.ChannelSenderFactory;
import com.pulsemsg.common.enums.ChannelType;
import com.pulsemsg.common.enums.RecordStatus;
import com.pulsemsg.entity.SendRecord;
import com.pulsemsg.mapper.SendRecordMapper;
import com.pulsemsg.mapper.SendTaskMapper;
import com.pulsemsg.ratelimit.ChannelRateLimitProperties;
import com.pulsemsg.ratelimit.RedisLuaRateLimiter;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDateTime;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * RocketMQ 消费核心处理器（由高优消费者与普通批量消费者共同复用）。
 *
 * <p>在 JUC 双隔离线程池内统一串联：毒丸消息防御、三层消费幂等闭环（Redis 完成态快判 + 短 TTL 并发防重锁
 * + MySQL 状态机二次确认）、下游渠道 Lua 令牌桶限流、多渠道策略工厂真实触达以及短编程式事务状态回写。
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class MessageConsumeDispatcher {

    private final ObjectMapper objectMapper;
    private final SendRecordMapper sendRecordMapper;
    private final SendTaskMapper sendTaskMapper;
    private final ConsumeIdempotencyGuard idempotencyGuard;
    private final RedisLuaRateLimiter redisLuaRateLimiter;
    private final ChannelRateLimitProperties channelRateLimitProperties;
    private final ChannelSenderFactory channelSenderFactory;
    private final TransactionTemplate transactionTemplate;

    /**
     * 执行单条 MQ 消息的三层幂等校验、下游令牌桶限流、真实投递与状态机流转。
     *
     * <p>主要处理流程：
     * 1. 反序列化 MqMessagePayload；毒丸坏消息（JsonProcessingException 或缺失 bizMsgId）直接确认丢弃；
     * 2. 第 1 层幂等（Redis 完成态快判）：调用 idempotencyGuard.isDone(bizMsgId)，为 true 直接 return 幂等跳过；
     * 3. 第 2 层幂等（Redis 短 TTL 并发锁）：调用 lockToken = idempotencyGuard.tryLock(bizMsgId)；
     *    若返回 null（另一条重复消息正在发送中），严禁 return 成功，必须抛出 RuntimeException 触发 RocketMQ RECONSUME_LATER 稍后重试；
     * 4. 进入 try { ... } finally { idempotencyGuard.unlockSafely(bizMsgId, lockToken); } 保护核心执行：
     *    a. 第 3 层幂等（MySQL 查库二次确认）：查 send_record，不存在直接 return；若 status == SUCCESS(1)，
     *       先调用 idempotencyGuard.markDone(bizMsgId) 回填完成态缓存再 return；若 status != INIT(0)（如 FAILED/BLOCKED 终态），
     *       直接 return 跳过下游投递且不写 done 缓存，避免阻断后续死信人工重放；
     *    b. 下游渠道令牌桶限流：通过 resolveChannelTag(payload.getChannelType()) 取渠道 Tag 并从 channelRateLimitProperties 查配置，
     *       若配置存在则调用 redisLuaRateLimiter.tryAcquireChannelToken(...)，被限流时打 warn 日志并抛 RuntimeException 触发 MQ 延后重试；
     *    c. 调用 sendToDownstream(payload) 发往下游（失败则 retry_count + 1 并重抛异常进 %RETRY%，保持 status=0）；
     *    d. 发送成功：在短编程式事务内执行状态机乐观条件更新 WHERE biz_msg_id=? AND status=0 -> status=1；
     *       仅当 rows > 0 时调用 sendTaskMapper.incrementSuccessCount(payload.getTaskId())；
     *       最后仅在更新命中（rows > 0）或二次查库确认为 SUCCESS(1) 时调用 idempotencyGuard.markDone(bizMsgId) 写入 24h 完成态缓存。
     *
     * @param payloadJson RocketMQ 消息 JSON 字符串
     * @param lane        消费通道标识（HIGH / NORMAL，用于日志追踪与监控区分）
     */
    public void consume(String payloadJson, String lane) {
        // 1. 反序列化 MQ 消息体；毒丸坏消息（格式错误或缺失 bizMsgId）直接确认丢弃，防止无限重试阻塞队列
        MqMessagePayload payload;
        try {
            payload = objectMapper.readValue(payloadJson, MqMessagePayload.class);
            if (payload == null || payload.getBizMsgId() == null || payload.getBizMsgId().isBlank()) {
                log.error("[{}] 捕获缺失 bizMsgId 的毒丸消息，直接确认丢弃。payload={}", lane, payloadJson);
                return;
            }
        } catch (JsonProcessingException e) {
            log.error("[{}] 捕获毒丸坏消息，直接确认丢弃。payload={}, err={}", lane, payloadJson, e.getMessage());
            return;
        }

        String bizMsgId = payload.getBizMsgId();

        // 2. 第 1 层幂等（Redis 完成态快判）：命中直接确认跳过，零 DB 查询
        if (idempotencyGuard.isDone(bizMsgId)) {
            log.debug("[{}] 命中 Redis 完成态缓存，幂等跳过，bizMsgId={}", lane, bizMsgId);
            return;
        }

        // 3. 第 2 层幂等（Redis 短 TTL 防并发锁）：抢锁失败必须抛异常让 RocketMQ RECONSUME_LATER，绝不能假成功吞消息
        String lockToken = idempotencyGuard.tryLock(bizMsgId);
        if (lockToken == null) {
            log.warn("[{}] 消息正在并发消费中，触发 RocketMQ 延后重试，bizMsgId={}", lane, bizMsgId);
            throw new RuntimeException("消息正在并发消费中，触发延后重试，bizMsgId=" + bizMsgId);
        }

        try {
            // 4. 第 3 层幂等（MySQL 查库二次确认）：已成功则回填 Redis 完成态缓存后跳过
            SendRecord record = sendRecordMapper.selectOne(
                    Wrappers.<SendRecord>lambdaQuery()
                            .eq(SendRecord::getBizMsgId, bizMsgId)
            );
            if (record == null) {
                log.warn("[{}] send_record 不存在，直接确认跳过，bizMsgId={}", lane, bizMsgId);
                return;
            }
            if (Integer.valueOf(RecordStatus.SUCCESS.getCode()).equals(record.getStatus())) {
                log.debug("[{}] DB 确认消息已发送成功，回填完成态缓存并跳过，bizMsgId={}", lane, bizMsgId);
                idempotencyGuard.markDone(bizMsgId);
                return;
            }
            if (!Integer.valueOf(RecordStatus.INIT.getCode()).equals(record.getStatus())) {
                // 已处于 FAILED(2) 或 BLOCKED(3) 终态：跳过下游发送且不写 done 缓存，避免阻断后续死信人工重放
                log.warn("[{}] send_record 非待发状态(status={})，跳过下游投递，bizMsgId={}",
                        lane, record.getStatus(), bizMsgId);
                return;
            }

            // 5. 下游渠道令牌桶限流：触发限流则抛异常走 RocketMQ 延迟重试，保护三方渠道不被打爆
            String channelTag = resolveChannelTag(payload.getChannelType());
            ChannelRateLimitProperties.BucketSpec spec = channelRateLimitProperties.getBucket(channelTag);
            if (spec != null && !redisLuaRateLimiter.tryAcquireChannelToken(
                    channelTag, spec.getCapacity(), spec.getRefillRate(), 1, channelRateLimitProperties.getTtlMs())) {
                log.warn("[{}] 下游渠道触发令牌桶限流，延后重试，bizMsgId={}, channelTag={}", lane, bizMsgId, channelTag);
                throw new RuntimeException("下游渠道触发令牌桶限流，延后重试，bizMsgId=" + bizMsgId + ", channelTag=" + channelTag);
            }

            // 6. 调用下游渠道执行实际发送；失败时递增重试次数并重抛异常，触发 RocketMQ 阶梯重试 (%RETRY%)
            try {
                sendToDownstream(payload);
            } catch (Exception e) {
                log.warn("[{}] 下游发送失败，将触发 RocketMQ 阶梯重试，bizMsgId={}, err={}",
                        lane, bizMsgId, e.getMessage());
                try {
                    LambdaUpdateWrapper<SendRecord> failWrapper = Wrappers.<SendRecord>lambdaUpdate()
                            .eq(SendRecord::getBizMsgId, bizMsgId)
                            .eq(SendRecord::getStatus, RecordStatus.INIT.getCode())
                            .setSql("retry_count = retry_count + 1")
                            .set(SendRecord::getFailReason, truncateReason(e.getMessage()));
                    sendRecordMapper.update(null, failWrapper);
                } catch (Exception updateEx) {
                    log.error("[{}] 更新失败重试计数异常，bizMsgId={}", lane, bizMsgId, updateEx);
                }
                throw new RuntimeException("消息消费失败，触发 RocketMQ 阶梯重试，bizMsgId=" + bizMsgId, e);
            }

            // 7. 发送成功：仅将“更新明细 SUCCESS(1) + 递增主任务成功数”收口在一个短编程式事务内（绝不把外部 HTTP 调用包进事务），
            //    保证两张表状态原子一致；且仅当本线程更新命中或二次查库确认为 SUCCESS(1) 时才写入 24h 完成态缓存
            AtomicBoolean canMarkDone = new AtomicBoolean(false);
            transactionTemplate.executeWithoutResult(txStatus -> {
                LambdaUpdateWrapper<SendRecord> successWrapper = Wrappers.<SendRecord>lambdaUpdate()
                        .eq(SendRecord::getBizMsgId, bizMsgId)
                        .eq(SendRecord::getStatus, RecordStatus.INIT.getCode())
                        .set(SendRecord::getStatus, RecordStatus.SUCCESS.getCode())
                        .set(SendRecord::getSentAt, LocalDateTime.now())
                        .set(SendRecord::getFailReason, "");
                int rows = sendRecordMapper.update(null, successWrapper);
                if (rows > 0) {
                    if (payload.getTaskId() != null) {
                        sendTaskMapper.incrementSuccessCount(payload.getTaskId());
                    }
                    canMarkDone.set(true);
                    log.debug("[{}] 消息消费发送成功，bizMsgId={}, taskId={}", lane, bizMsgId, payload.getTaskId());
                } else {
                    SendRecord latest = sendRecordMapper.selectOne(
                            Wrappers.<SendRecord>lambdaQuery().eq(SendRecord::getBizMsgId, bizMsgId)
                    );
                    if (latest != null && Integer.valueOf(RecordStatus.SUCCESS.getCode()).equals(latest.getStatus())) {
                        canMarkDone.set(true);
                    }
                    log.warn("[{}] 状态机乐观更新未命中(latestStatus={})，bizMsgId={}",
                            lane, latest != null ? latest.getStatus() : null, bizMsgId);
                }
            });
            if (canMarkDone.get()) {
                idempotencyGuard.markDone(bizMsgId);
            }
        } finally {
            idempotencyGuard.unlockSafely(bizMsgId, lockToken);
        }

    }

    private String resolveChannelTag(Integer channelType) {
        if (channelType == null) return null;
        try {
            return ChannelType.fromCode(channelType).getTag();
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    /**
     * 通过策略工厂路由到对应下游发送渠道执行真实投递（MockSMS / 真实 SMTP 邮件 / 钉钉与飞书 Webhook）。
     *
     * <p>主要处理流程：
     * 1. 调用 channelSenderFactory.getSender(payload.getChannelType()) 按渠道编码 O(1) 定位发送器；
     * 2. 调用 sender.send(payload) 执行真实触达（发送失败抛出异常由上层触发 RocketMQ 阶梯重试）。
     *
     * @param payload 反序列化后的 MQ 消息载荷
     */
    private void sendToDownstream(MqMessagePayload payload) {
        channelSenderFactory.getSender(payload.getChannelType()).send(payload);
    }

    private String truncateReason(String reason) {
        if (reason == null) return "";
        return reason.length() <= 500 ? reason : reason.substring(0, 500);
    }
}
