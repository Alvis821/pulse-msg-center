package com.pulsemsg.mq;

import com.baomidou.mybatisplus.core.conditions.update.LambdaUpdateWrapper;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.pulsemsg.common.enums.RecordStatus;
import com.pulsemsg.dto.MockSmsSendReq;
import com.pulsemsg.entity.SendRecord;
import com.pulsemsg.mapper.SendRecordMapper;
import com.pulsemsg.mapper.SendTaskMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClient;

import java.time.LocalDateTime;

/**
 * RocketMQ 消费核心处理器（由高优消费者与普通批量消费者共同复用）。
 *
 * <p>演进路线（分层叠加、零返工）：
 * 1. Day 9：反序列化 MqMessagePayload -> 调下游发送 -> 乐观更新 send_record 与原子递增 send_task；
 * 2. Day 10：由双 Topic 消费者提交到 JUC 高优/批量双隔离线程池执行；
 * 3. Day 11：接入三层消费幂等闭环（Redis done + 短锁 + DB 确认）与下游 Lua 令牌桶限流；
 * 4. Day 12：将 sendToDownstream 升级为 ChannelSenderFactory 策略工厂（真实 SMTP / Webhook / MockSMS）。
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class MessageConsumeDispatcher {

    private final ObjectMapper objectMapper;
    private final SendRecordMapper sendRecordMapper;
    private final SendTaskMapper sendTaskMapper;
    private final RestClient restClient;

    @Value("${pulse.mock-sms.base-url:http://127.0.0.1:8080/mock/sms/send}")
    private String mockSmsBaseUrl;

    /**
     * 执行单条 MQ 消息的真实消费投递与状态机流转。
     *
     * <p>主要处理流程：
     * 1. 用 objectMapper.readValue(payloadJson, MqMessagePayload.class) 反序列化消息体；
     *    若捕获 JsonProcessingException（毒丸坏消息），打印 error 日志并直接 return 消费确认，绝不无限重试；
     * 2. 基础防重检查（Day 11 将升级为三层幂等闭环）：按 bizMsgId 查 send_record，
     *    若不存在或 status 已等于 SUCCESS(1)，直接打印 debug/info 日志并 return；
     * 3. 调用 sendToDownstream(payload) 发往下游网关；
     * 4. 发送成功：执行状态机乐观条件更新
     *    UPDATE send_record SET status=1, sent_at=NOW(), fail_reason='' WHERE biz_msg_id=? AND status=0；
     *    仅当受影响行数 rows > 0 时，调用 sendTaskMapper.incrementSuccessCount(payload.getTaskId()) 原子加 1；
     * 5. 发送失败（catch Exception）：使用 SQL 将 send_record.retry_count + 1 并记录截断后的 fail_reason
     *    （保持 status=0 INIT 以便重试），最后重新抛出 RuntimeException 通知 RocketMQ 触发阶梯重试（%RETRY%）。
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

        // 2. 基础 DB 幂等检查（Day 11 将升级为 Redis done + 短锁 + DB 查库三层幂等闭环）
        SendRecord record = sendRecordMapper.selectOne(
                Wrappers.<SendRecord>lambdaQuery()
                        .eq(SendRecord::getBizMsgId, payload.getBizMsgId())
        );
        if (record == null) {
            log.warn("[{}] send_record 不存在，直接确认跳过，bizMsgId={}", lane, payload.getBizMsgId());
            return;
        }
        if (Integer.valueOf(RecordStatus.SUCCESS.getCode()).equals(record.getStatus())) {
            log.debug("[{}] 消息已发送成功，幂等跳过，bizMsgId={}", lane, payload.getBizMsgId());
            return;
        }

        // 3. 调用下游渠道执行实际发送；失败时递增重试次数并重抛异常，触发 RocketMQ 阶梯重试 (%RETRY%)
        try {
            sendToDownstream(payload);
        } catch (Exception e) {
            log.warn("[{}] 下游发送失败，将触发 RocketMQ 阶梯重试，bizMsgId={}, err={}",
                    lane, payload.getBizMsgId(), e.getMessage());
            try {
                LambdaUpdateWrapper<SendRecord> failWrapper = Wrappers.<SendRecord>lambdaUpdate()
                        .eq(SendRecord::getBizMsgId, payload.getBizMsgId())
                        .eq(SendRecord::getStatus, RecordStatus.INIT.getCode())
                        .setSql("retry_count = retry_count + 1")
                        .set(SendRecord::getFailReason, truncateReason(e.getMessage()));
                sendRecordMapper.update(null, failWrapper);
            } catch (Exception updateEx) {
                log.error("[{}] 更新失败重试计数异常，bizMsgId={}", lane, payload.getBizMsgId(), updateEx);
            }
            throw new RuntimeException("消息消费失败，触发 RocketMQ 阶梯重试，bizMsgId=" + payload.getBizMsgId(), e);
        }

        // 4. 发送成功：执行状态机乐观条件更新（WHERE biz_msg_id=? AND status=0），命中才原子递增主任务成功数
        LambdaUpdateWrapper<SendRecord> successWrapper = Wrappers.<SendRecord>lambdaUpdate()
                .eq(SendRecord::getBizMsgId, payload.getBizMsgId())
                .eq(SendRecord::getStatus, RecordStatus.INIT.getCode())
                .set(SendRecord::getStatus, RecordStatus.SUCCESS.getCode())
                .set(SendRecord::getSentAt, LocalDateTime.now())
                .set(SendRecord::getFailReason, "");
        int rows = sendRecordMapper.update(null, successWrapper);
        if (rows > 0) {
            if (payload.getTaskId() != null) {
                sendTaskMapper.incrementSuccessCount(payload.getTaskId());
            }
            log.debug("[{}] 消息消费发送成功，bizMsgId={}, taskId={}", lane, payload.getBizMsgId(), payload.getTaskId());
        } else {
            log.warn("[{}] 状态机乐观更新未命中（可能已被并发消费完成），bizMsgId={}", lane, payload.getBizMsgId());
        }
    }

    /**
     * 调用下游触达渠道执行实际发送（Day 9 先统一调用 MockSmsController，Day 12 替换为策略工厂路由）。
     *
     * <p>主要处理流程：
     * 1. 构造 MockSmsSendReq（bizMsgId、phone=payload.getReceiver()、content=payload.getRenderedContent()）；
     * 2. 使用 restClient.post().uri(mockSmsBaseUrl).contentType(MediaType.APPLICATION_JSON).body(req).retrieve().toBodilessEntity() 发起调用；
     * 3. 若下游返回 503 或超时，RestClient 自动抛出异常，交由上层 consume 捕获并触发 MQ 重试。
     *
     * @param payload 反序列化后的 MQ 消息载荷
     */
    private void sendToDownstream(MqMessagePayload payload) {
        // 1. 构造下游网关请求体（Day 12 将升级为 ChannelSenderFactory 多渠道策略路由）
        MockSmsSendReq req = new MockSmsSendReq();
        req.setBizMsgId(payload.getBizMsgId());
        req.setPhone(payload.getReceiver());
        req.setContent(payload.getRenderedContent());

        // 2. 发起 HTTP 调用（5xx 或超时自动抛异常，触发 MQ 重试）
        restClient.post()
                .uri(mockSmsBaseUrl)
                .contentType(MediaType.APPLICATION_JSON)
                .body(req)
                .retrieve()
                .toBodilessEntity();
    }

    private String truncateReason(String reason) {
        if (reason == null) {
            return "";
        }
        return reason.length() <= 500 ? reason : reason.substring(0, 500);
    }
}
