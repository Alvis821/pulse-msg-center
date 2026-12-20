package com.pulsemsg.mq;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.baomidou.mybatisplus.core.conditions.update.LambdaUpdateWrapper;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.pulsemsg.common.BizException;
import com.pulsemsg.common.enums.ChannelType;
import com.pulsemsg.common.enums.RecordStatus;
import com.pulsemsg.entity.DlqAlertLog;
import com.pulsemsg.entity.SendRecord;
import com.pulsemsg.mapper.DlqAlertLogMapper;
import com.pulsemsg.mapper.SendRecordMapper;
import com.pulsemsg.mapper.SendTaskMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.common.message.MessageExt;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.util.StringUtils;

import java.nio.charset.StandardCharsets;
import java.util.Objects;

/**
 * 死信队列（%DLQ%）异常落库告警与人工一键重放核心服务。
 *
 * <p>负责承接高优/普通通道重试耗尽后的死信消息：将 send_record 推进到 FAILED(2) 终态、
 * 落库 dlq_alert_log 触发告警，并支持排障后重置状态机与重新投递至原 Topic 实现零丢消息自愈。
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class DlqAlertService {

    private final ObjectMapper objectMapper;
    private final DlqAlertLogMapper dlqAlertLogMapper;
    private final SendRecordMapper sendRecordMapper;
    private final SendTaskMapper sendTaskMapper;
    private final MessageProducer messageProducer;

    /**
     * 处理进入死信队列（%DLQ%）的消息：收口明细终态、递增任务失败数并落库告警表。
     *
     * <p>主要处理流程：
     * 1. 校验 message 及 body 非空，按 UTF-8 解码为 JSON 并反序列化为 MqMessagePayload（毒丸消息或缺失 bizMsgId 直接打 error 日志返回）；
     * 2. 查询 send_record 获取最近一次 fail_reason 作为 errorMessage（为空则兜底拼接 reconsumeTimes 说明）；
     * 3. 执行状态机乐观条件更新 WHERE biz_msg_id=? AND status=0 -> status=2(FAILED) 与 fail_reason；
     *    仅当 rows > 0 且 taskId 非空时调用 sendTaskMapper.incrementFailCount(taskId)，防止死信重复投递导致失败数翻倍；
     * 4. 幂等校验 dlq_alert_log 是否已存在该 bizMsgId 且 handle_status=0(待处理) 的告警记录，已存在则打 warn 日志跳过；
     * 5. 组装 DlqAlertLog（originalTopic 优先取 fallbackOriginalTopic，mqMsgId 兜底 ""，handleStatus=0）落库，并打 error 级告警日志。
     *
     * @param message               RocketMQ 死信消息对象
     * @param fallbackOriginalTopic 对应的原始业务 Topic（TOPIC_MSG_HIGH / TOPIC_MSG_NORMAL）
     */
    @Transactional(rollbackFor = Exception.class)
    public void handleDeadLetter(MessageExt message, String fallbackOriginalTopic) {
        // 1. 校验消息体非空并反序列化；毒丸坏消息直接打 error 日志 ACK 丢弃，防死信消费者无限自旋
        if (message == null || message.getBody() == null || message.getBody().length == 0) {
            log.error("收到空死信消息，直接确认丢弃，msgId={}", message != null ? message.getMsgId() : null);
            return;
        }
        String body = new String(message.getBody(), StandardCharsets.UTF_8);
        MqMessagePayload payload;
        try {
            payload = objectMapper.readValue(body, MqMessagePayload.class);
        } catch (JsonProcessingException e) {
            log.error("死信消息反序列化失败，直接确认丢弃，msgId={}, body={}, err={}",
                    message.getMsgId(), body, e.getMessage());
            return;
        }
        if (payload == null || !StringUtils.hasText(payload.getBizMsgId())) {
            log.error("死信消息缺失 bizMsgId，直接确认丢弃，msgId={}, body={}", message.getMsgId(), body);
            return;
        }

        String bizMsgId = payload.getBizMsgId();

        // 2. 查 send_record 提取最近一次真实失败原因；若记录已成功（极端重复投递场景）则不误报警
        SendRecord record = sendRecordMapper.selectOne(
                Wrappers.<SendRecord>lambdaQuery().eq(SendRecord::getBizMsgId, bizMsgId)
        );
        if (record != null && Integer.valueOf(RecordStatus.SUCCESS.getCode()).equals(record.getStatus())) {
            log.warn("对应消息已在 DB 标记为 SUCCESS，跳过死信落库，bizMsgId={}", bizMsgId);
            return;
        }
        String errorMessage = (record != null && StringUtils.hasText(record.getFailReason()))
                ? record.getFailReason()
                : "消费重试耗尽进入死信队列，reconsumeTimes=" + message.getReconsumeTimes();

        // 3. 乐观条件更新 send_record：0(INIT) -> 2(FAILED)；仅 rows > 0 才递增主任务失败数，防重复投递翻倍记账
        LambdaUpdateWrapper<SendRecord> failWrapper = Wrappers.<SendRecord>lambdaUpdate()
                .eq(SendRecord::getBizMsgId, bizMsgId)
                .eq(SendRecord::getStatus, RecordStatus.INIT.getCode())
                .set(SendRecord::getStatus, RecordStatus.FAILED.getCode())
                .set(SendRecord::getFailReason, truncateError(errorMessage));
        int rows = sendRecordMapper.update(null, failWrapper);
        if (rows > 0 && payload.getTaskId() != null) {
            sendTaskMapper.incrementFailCount(payload.getTaskId());
        }

        // 4. 幂等校验：若已存在该 bizMsgId 的待处理(0)告警则跳过；重放后若再次死信仍允许生成新告警
        Long pendingCount = dlqAlertLogMapper.selectCount(
                Wrappers.<DlqAlertLog>lambdaQuery()
                        .eq(DlqAlertLog::getBizMsgId, bizMsgId)
                        .eq(DlqAlertLog::getHandleStatus, DlqAlertLog.HANDLE_PENDING)
        );
        if (pendingCount != null && pendingCount > 0) {
            log.warn("死信待处理告警已存在，幂等跳过落库，bizMsgId={}", bizMsgId);
            return;
        }

        // 5. 组装并落库 dlq_alert_log（NOT NULL 字段全部做空兜底），打印 error 级告警日志
        String originalTopic = StringUtils.hasText(fallbackOriginalTopic)
                ? fallbackOriginalTopic
                : messageProducer.resolveTopic(payload.getPriority());

        DlqAlertLog alertLog = new DlqAlertLog();
        alertLog.setBizMsgId(bizMsgId);
        alertLog.setMqMsgId(message.getMsgId() != null ? message.getMsgId() : "");
        alertLog.setOriginalTopic(originalTopic);
        alertLog.setChannelType(payload.getChannelType() != null ? payload.getChannelType() : 0);
        alertLog.setReceiver(payload.getReceiver() != null ? payload.getReceiver() : "");
        alertLog.setPayload(body);
        alertLog.setErrorMessage(truncateError(errorMessage));
        alertLog.setHandleStatus(DlqAlertLog.HANDLE_PENDING);
        dlqAlertLogMapper.insert(alertLog);

        log.error("[DLQ告警] 消息重试耗尽已入死信表，alertId={}, bizMsgId={}, topic={}, channelType={}, receiver={}, err={}",
                alertLog.getId(), bizMsgId, originalTopic, alertLog.getChannelType(), alertLog.getReceiver(), errorMessage);
    }

    /**
     * 分页查询死信异常告警列表（按创建时间与主键倒序）。
     *
     * <p>主要处理流程：
     * 1. 对 pageNum 兜底 >= 1，对 pageSize 兜底限制在 [1, 100]；
     * 2. 构建 LambdaQueryWrapper：当 handleStatus 非空时按 handleStatus 精确过滤，并按 createdAt DESC、id DESC 排序；
     * 3. 调用 dlqAlertLogMapper.selectPage(new Page<>(safePageNum, safePageSize), wrapper) 返回分页结果。
     *
     * @param handleStatus 处理状态筛选（可选：0-待处理 1-已重放 2-已忽略）
     * @param pageNum      当前页码
     * @param pageSize     每页条数
     * @return 死信告警分页结果
     */
    public Page<DlqAlertLog> pageAlerts(Integer handleStatus, int pageNum, int pageSize) {
        if (pageNum <= 0 || pageSize > 100 || pageSize < 1) {
            log.warn("分页参数超出范围，已自动兜底修正，pageNum={}, pageSize={}", pageNum, pageSize);
        }

        int safePageNum = Math.max(pageNum, 1);
        int safePageSize = Math.min(Math.max(pageSize, 1), 100);

        LambdaQueryWrapper<DlqAlertLog> wrapper = new LambdaQueryWrapper<>();
        if (handleStatus != null) wrapper.eq(DlqAlertLog::getHandleStatus, handleStatus);
        wrapper.orderByDesc(DlqAlertLog::getCreatedAt).orderByDesc(DlqAlertLog::getId);

        return dlqAlertLogMapper.selectPage(new Page<>(safePageNum, safePageSize), wrapper);
    }

    /**
     * 人工一键重放单条死信告警记录：重置消息状态机并重新同步投递到原 Topic。
     *
     * <p>主要处理流程：
     * 1. 按 alertId 查询 DlqAlertLog，不存在抛 404 BizException；若已是 HANDLE_REPLAYED(1) 抛 409 BizException；
     * 2. 反序列化 alert.getPayload() 为 MqMessagePayload（解析失败抛 400 BizException）；
     *    再查 send_record，若已为 SUCCESS(1) 抛 409 BizException 防止重复触达；
     * 3. 乐观条件更新 dlq_alert_log：WHERE id=? AND handle_status != 1 -> SET handle_status=1，rows == 0 抛 409 防并发双击重放；
     * 4. 乐观条件重置 send_record：WHERE biz_msg_id=? AND status=2(FAILED) -> SET status=0(INIT), retry_count=0, fail_reason=''；
     *    若 record 存在但受影响行数为 0（当前非失败终态），抛出 409 BizException 回滚事务；
     *    仅当 rows > 0 且 taskId 非空时调用 sendTaskMapper.decrementFailCountOnReplay(taskId) 回退主任务失败数；
     * 5. 解析原 Topic 与渠道 Tag，调用 messageProducer.sendSync(...) 投递 MQ（放在事务末尾：投递失败则整个事务回滚，状态不丢失）；
     * 6. 重新查询并返回最新 DlqAlertLog。
     *
     * @param alertId 死信告警记录主键 ID
     * @return 更新为已重放状态的告警记录
     */
    @Transactional(rollbackFor = Exception.class)
    public DlqAlertLog replay(Long alertId) {
        // 1. 查告警记录：不存在拦 404，已重放拦 409
        if (alertId == null) throw new BizException(400, "死信告警 ID 不能为空");
        DlqAlertLog alert = dlqAlertLogMapper.selectById(alertId);
        if (alert == null) throw new BizException(404, "死信告警记录不存在: " + alertId);
        if (Integer.valueOf(DlqAlertLog.HANDLE_REPLAYED).equals(alert.getHandleStatus())) {
            throw new BizException(409, "该死信告警已重放，请勿重复操作: " + alertId);
        }

        // 2. 反序列化载荷；再查 send_record，若已发送成功则禁止重放防重复触达
        if (!StringUtils.hasText(alert.getPayload())) throw new BizException(400, "死信消息载荷为空，无法重放: " + alertId);
        MqMessagePayload payload;
        try {
            payload = objectMapper.readValue(alert.getPayload(), MqMessagePayload.class);
        } catch (JsonProcessingException e) {
            throw new BizException(400, "死信消息载荷损坏，无法重放: " + alertId);
        }
        if (payload == null || !StringUtils.hasText(payload.getBizMsgId())) {
            throw new BizException(400, "死信消息缺失 bizMsgId，无法重放: " + alertId);
        }
        String bizMsgId = payload.getBizMsgId();

        SendRecord record = sendRecordMapper.selectOne(
                Wrappers.<SendRecord>lambdaQuery().eq(SendRecord::getBizMsgId, bizMsgId)
        );
        if (record != null && Integer.valueOf(RecordStatus.SUCCESS.getCode()).equals(record.getStatus())) {
            throw new BizException(409, "对应消息已发送成功，禁止重复重放: " + bizMsgId);
        }

        // 3. 乐观条件更新 dlq_alert_log：WHERE id=? AND handle_status != 1 -> 1（防并发双击，同时允许误忽略后补救重放）
        LambdaUpdateWrapper<DlqAlertLog> alertWrapper = Wrappers.<DlqAlertLog>lambdaUpdate()
                .eq(DlqAlertLog::getId, alertId)
                .ne(DlqAlertLog::getHandleStatus, DlqAlertLog.HANDLE_REPLAYED)
                .set(DlqAlertLog::getHandleStatus, DlqAlertLog.HANDLE_REPLAYED);
        int alertRows = dlqAlertLogMapper.update(null, alertWrapper);
        if (alertRows == 0) throw new BizException(409, "该死信告警已被并发重放，请勿重复操作: " + alertId);

        // 4. 乐观条件重置 send_record：2(FAILED) -> 0(INIT)，仅命中时回退主任务 fail_count 并置 status=1(执行中)
        LambdaUpdateWrapper<SendRecord> recordWrapper = Wrappers.<SendRecord>lambdaUpdate()
                .eq(SendRecord::getBizMsgId, bizMsgId)
                .eq(SendRecord::getStatus, RecordStatus.FAILED.getCode())
                .set(SendRecord::getStatus, RecordStatus.INIT.getCode())
                .set(SendRecord::getRetryCount, 0)
                .set(SendRecord::getFailReason, "");
        int recordRows = sendRecordMapper.update(null, recordWrapper);
        if (record != null && recordRows == 0) {
            throw new BizException(409, "对应消息当前非失败终态，无法执行重放: " + bizMsgId);
        }
        if (recordRows > 0 && payload.getTaskId() != null) {
            sendTaskMapper.decrementFailCountOnReplay(payload.getTaskId());
        }

        // 5. 解析原 Topic 与渠道 Tag，在事务末尾同步重投 MQ（Broker 异常时整个事务回滚，告警与状态均不丢失）
        String topic = StringUtils.hasText(alert.getOriginalTopic())
                ? alert.getOriginalTopic()
                : messageProducer.resolveTopic(payload.getPriority());
        String tag = resolveChannelTag(payload.getChannelType());
        messageProducer.sendSync(topic, tag, bizMsgId, alert.getPayload());

        log.info("死信消息人工重放投递成功，alertId={}, bizMsgId={}, topic={}, tag={}", alertId, bizMsgId, topic, tag);

        // 6. 重新查询并返回最新记录
        return dlqAlertLogMapper.selectById(alertId);
    }

    /**
     * 将待处理的死信告警记录标记为已忽略（适用于已知无效号码/无需补发的异常）。
     *
     * <p>主要处理流程：
     * 1. 按 alertId 查询 DlqAlertLog，不存在抛 404 BizException；
     * 2. 若已是 HANDLE_REPLAYED(1) 抛 409 BizException；若已是 HANDLE_IGNORED(2) 直接幂等返回；
     * 3. 乐观条件更新 WHERE id=? AND handle_status=0 -> SET handle_status=2，rows == 0 抛 409 BizException；
     * 4. 重新查询并返回最新 DlqAlertLog。
     *
     * @param alertId 死信告警记录主键 ID
     * @return 更新为已忽略状态的告警记录
     */
    public DlqAlertLog ignore(Long alertId) {
        if (alertId == null) throw new BizException(400, "死信告警 ID 不能为空");
        DlqAlertLog alert = dlqAlertLogMapper.selectById(alertId);
        if (alert == null) throw new BizException(404, "死信告警记录不存在, alertId=" + alertId);

        if (Objects.equals(alert.getHandleStatus(), DlqAlertLog.HANDLE_REPLAYED)) {
            throw new BizException(409, "该告警记录已重放, 不允许忽略, alertId=" + alertId);
        }
        if (Objects.equals(alert.getHandleStatus(), DlqAlertLog.HANDLE_IGNORED)) return alert;
        int rows = dlqAlertLogMapper.update(null,
                new LambdaUpdateWrapper<DlqAlertLog>()
                        .eq(DlqAlertLog::getId, alertId)
                        .eq(DlqAlertLog::getHandleStatus, DlqAlertLog.HANDLE_PENDING)
                        .set(DlqAlertLog::getHandleStatus, DlqAlertLog.HANDLE_IGNORED));
        if (rows == 0) throw new BizException(409, "告警记录状态已被并发修改, 忽略操作失败, alertId=" + alertId);

        return dlqAlertLogMapper.selectById(alertId);

    }

    /**
     * 根据渠道编码解析 RocketMQ Tag（SMS / EMAIL / WEBHOOK），非法编码返回 null。
     *
     * @param channelType 渠道类型编码
     * @return 对应渠道 Tag 或 null
     */
    private String resolveChannelTag(Integer channelType) {
        if (channelType == null) return null;
        try {
            return ChannelType.fromCode(channelType).getTag();
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    /**
     * 截断超长错误原因，避免超出 send_record.fail_reason（VARCHAR 512）字段上限。
     *
     * @param reason 原始异常文本
     * @return 长度不超过 500 字符的错误摘要
     */
    private String truncateError(String reason) {
        if (!StringUtils.hasText(reason)) return "";
        return reason.length() <= 500 ? reason : reason.substring(0, 500);
    }
}
