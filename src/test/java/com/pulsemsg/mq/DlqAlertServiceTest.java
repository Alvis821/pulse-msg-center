package com.pulsemsg.mq;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.core.metadata.TableInfoHelper;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.pulsemsg.common.BizException;
import com.pulsemsg.common.enums.ChannelType;
import com.pulsemsg.common.enums.Priority;
import com.pulsemsg.common.enums.RecordStatus;
import com.pulsemsg.entity.DlqAlertLog;
import com.pulsemsg.entity.SendRecord;
import com.pulsemsg.mapper.DlqAlertLogMapper;
import com.pulsemsg.mapper.SendRecordMapper;
import com.pulsemsg.mapper.SendTaskMapper;
import org.apache.ibatis.builder.MapperBuilderAssistant;
import org.apache.rocketmq.common.message.MessageExt;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Day 13 死信队列异常落库与人工一键重放核心服务单元测试（纯 Mockito 隔离验证状态机、防并发与边界条件）。
 */
class DlqAlertServiceTest {

    private ObjectMapper objectMapper;
    private DlqAlertLogMapper dlqAlertLogMapper;
    private SendRecordMapper sendRecordMapper;
    private SendTaskMapper sendTaskMapper;
    private MessageProducer messageProducer;
    private DlqAlertService dlqAlertService;

    @BeforeAll
    static void initMyBatisPlusLambdaCache() {
        MybatisConfiguration configuration = new MybatisConfiguration();
        MapperBuilderAssistant assistant = new MapperBuilderAssistant(configuration, "");
        TableInfoHelper.initTableInfo(assistant, SendRecord.class);
        TableInfoHelper.initTableInfo(assistant, DlqAlertLog.class);
    }

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper();
        dlqAlertLogMapper = mock(DlqAlertLogMapper.class);
        sendRecordMapper = mock(SendRecordMapper.class);
        sendTaskMapper = mock(SendTaskMapper.class);
        messageProducer = mock(MessageProducer.class);
        dlqAlertService = new DlqAlertService(
                objectMapper, dlqAlertLogMapper, sendRecordMapper, sendTaskMapper, messageProducer
        );
    }

    @Test
    void shouldPersistDlqAlertAndMarkRecordFailedWithTaskFailCountIncrement() throws Exception {
        MqMessagePayload payload = MqMessagePayload.builder()
                .bizMsgId("DLQ-TEST-001")
                .taskId(1001L)
                .templateCode("AUTH_LOGIN_CODE")
                .channelType(ChannelType.MOCK_SMS.getCode())
                .priority(Priority.HIGH.getCode())
                .receiver("13800138000")
                .renderedTitle("")
                .renderedContent("验证码 123456")
                .build();
        String json = objectMapper.writeValueAsString(payload);
        MessageExt messageExt = buildMessageExt("MQ-MSG-001", json, 3);

        SendRecord existingRecord = new SendRecord();
        existingRecord.setBizMsgId("DLQ-TEST-001");
        existingRecord.setStatus(RecordStatus.INIT.getCode());
        existingRecord.setFailReason("MockSms 503 Service Unavailable");

        when(sendRecordMapper.selectOne(any())).thenReturn(existingRecord);
        when(sendRecordMapper.update(isNull(), any())).thenReturn(1);
        when(dlqAlertLogMapper.selectCount(any())).thenReturn(0L);

        dlqAlertService.handleDeadLetter(messageExt, "TOPIC_MSG_HIGH");

        verify(sendTaskMapper, times(1)).incrementFailCount(1001L);
        ArgumentCaptor<DlqAlertLog> captor = ArgumentCaptor.forClass(DlqAlertLog.class);
        verify(dlqAlertLogMapper, times(1)).insert(captor.capture());

        DlqAlertLog inserted = captor.getValue();
        assertEquals("DLQ-TEST-001", inserted.getBizMsgId());
        assertEquals("MQ-MSG-001", inserted.getMqMsgId());
        assertEquals("TOPIC_MSG_HIGH", inserted.getOriginalTopic());
        assertEquals(ChannelType.MOCK_SMS.getCode(), inserted.getChannelType());
        assertEquals("13800138000", inserted.getReceiver());
        assertEquals("MockSms 503 Service Unavailable", inserted.getErrorMessage());
        assertEquals(DlqAlertLog.HANDLE_PENDING, inserted.getHandleStatus());
    }

    @Test
    void shouldIgnorePoisonAlreadySuccessAndDuplicatePendingDlqMessages() throws Exception {
        // 1. 毒丸坏 JSON 直接确认丢弃，不碰 DB
        dlqAlertService.handleDeadLetter(buildMessageExt("MQ-BAD", "{bad-json", 3), "TOPIC_MSG_NORMAL");
        verify(sendRecordMapper, never()).selectOne(any());
        verify(dlqAlertLogMapper, never()).insert(any(DlqAlertLog.class));

        // 2. DB 已经 SUCCESS(1) 的消息跳过不报警
        MqMessagePayload payload = MqMessagePayload.builder()
                .bizMsgId("DLQ-TEST-002")
                .taskId(1002L)
                .channelType(ChannelType.MOCK_SMS.getCode())
                .priority(Priority.NORMAL.getCode())
                .receiver("13800138001")
                .build();
        String json = objectMapper.writeValueAsString(payload);

        SendRecord successRecord = new SendRecord();
        successRecord.setBizMsgId("DLQ-TEST-002");
        successRecord.setStatus(RecordStatus.SUCCESS.getCode());
        when(sendRecordMapper.selectOne(any())).thenReturn(successRecord);

        dlqAlertService.handleDeadLetter(buildMessageExt("MQ-OK", json, 3), "TOPIC_MSG_NORMAL");
        verify(sendRecordMapper, never()).update(isNull(), any());
        verify(dlqAlertLogMapper, never()).insert(any(DlqAlertLog.class));

        // 3. 重复投递同一死信：send_record 乐观更新返回 0 不重复加 fail_count，已有 pending 告警不重复插表
        SendRecord failedRecord = new SendRecord();
        failedRecord.setBizMsgId("DLQ-TEST-002");
        failedRecord.setStatus(RecordStatus.FAILED.getCode());
        when(sendRecordMapper.selectOne(any())).thenReturn(failedRecord);
        when(sendRecordMapper.update(isNull(), any())).thenReturn(0);
        when(dlqAlertLogMapper.selectCount(any())).thenReturn(1L);

        dlqAlertService.handleDeadLetter(buildMessageExt("MQ-DUP", json, 3), "TOPIC_MSG_NORMAL");
        verify(sendTaskMapper, never()).incrementFailCount(any());
        verify(dlqAlertLogMapper, never()).insert(any(DlqAlertLog.class));
    }

    @Test
    void shouldReplayDeadLetterAndResetRecordAndDecrementFailCount() throws Exception {
        MqMessagePayload payload = MqMessagePayload.builder()
                .bizMsgId("DLQ-REPLAY-001")
                .taskId(2001L)
                .channelType(ChannelType.MOCK_SMS.getCode())
                .priority(Priority.HIGH.getCode())
                .receiver("13900139000")
                .renderedContent("重放测试")
                .build();
        String json = objectMapper.writeValueAsString(payload);

        DlqAlertLog pendingAlert = new DlqAlertLog();
        pendingAlert.setId(10L);
        pendingAlert.setBizMsgId("DLQ-REPLAY-001");
        pendingAlert.setOriginalTopic("TOPIC_MSG_HIGH");
        pendingAlert.setPayload(json);
        pendingAlert.setHandleStatus(DlqAlertLog.HANDLE_PENDING);

        DlqAlertLog replayedAlert = new DlqAlertLog();
        replayedAlert.setId(10L);
        replayedAlert.setHandleStatus(DlqAlertLog.HANDLE_REPLAYED);

        SendRecord failedRecord = new SendRecord();
        failedRecord.setBizMsgId("DLQ-REPLAY-001");
        failedRecord.setStatus(RecordStatus.FAILED.getCode());

        when(dlqAlertLogMapper.selectById(10L)).thenReturn(pendingAlert, replayedAlert);
        when(sendRecordMapper.selectOne(any())).thenReturn(failedRecord);
        when(dlqAlertLogMapper.update(isNull(), any())).thenReturn(1);
        when(sendRecordMapper.update(isNull(), any())).thenReturn(1);

        DlqAlertLog result = dlqAlertService.replay(10L);

        assertEquals(DlqAlertLog.HANDLE_REPLAYED, result.getHandleStatus());
        verify(sendTaskMapper, times(1)).decrementFailCountOnReplay(2001L);
        verify(messageProducer, times(1)).sendSync("TOPIC_MSG_HIGH", "SMS", "DLQ-REPLAY-001", json);
    }

    @Test
    void shouldGuardReplayAgainst404AlreadyReplayedAlreadySuccessConcurrentAndBrokerFailure() throws Exception {
        // 404 不存在
        when(dlqAlertLogMapper.selectById(999L)).thenReturn(null);
        BizException notFound = assertThrows(BizException.class, () -> dlqAlertService.replay(999L));
        assertEquals(404, notFound.getCode());

        // 409 已重放
        DlqAlertLog alreadyReplayed = new DlqAlertLog();
        alreadyReplayed.setId(11L);
        alreadyReplayed.setHandleStatus(DlqAlertLog.HANDLE_REPLAYED);
        when(dlqAlertLogMapper.selectById(11L)).thenReturn(alreadyReplayed);
        BizException dupReplay = assertThrows(BizException.class, () -> dlqAlertService.replay(11L));
        assertEquals(409, dupReplay.getCode());

        // 409 对应明细已经 SUCCESS
        MqMessagePayload payload = MqMessagePayload.builder()
                .bizMsgId("DLQ-REPLAY-002")
                .taskId(2002L)
                .channelType(ChannelType.EMAIL.getCode())
                .priority(Priority.HIGH.getCode())
                .build();
        String json = objectMapper.writeValueAsString(payload);

        DlqAlertLog pendingAlert = new DlqAlertLog();
        pendingAlert.setId(12L);
        pendingAlert.setOriginalTopic("TOPIC_MSG_HIGH");
        pendingAlert.setPayload(json);
        pendingAlert.setHandleStatus(DlqAlertLog.HANDLE_PENDING);
        when(dlqAlertLogMapper.selectById(12L)).thenReturn(pendingAlert);

        SendRecord successRecord = new SendRecord();
        successRecord.setStatus(RecordStatus.SUCCESS.getCode());
        when(sendRecordMapper.selectOne(any())).thenReturn(successRecord);

        BizException alreadySuccess = assertThrows(BizException.class, () -> dlqAlertService.replay(12L));
        assertEquals(409, alreadySuccess.getCode());

        // 409 并发双击导致乐观更新返回 0
        SendRecord failedRecord = new SendRecord();
        failedRecord.setStatus(RecordStatus.FAILED.getCode());
        when(sendRecordMapper.selectOne(any())).thenReturn(failedRecord);
        when(dlqAlertLogMapper.update(isNull(), any())).thenReturn(0);
        BizException concurrentConflict = assertThrows(BizException.class, () -> dlqAlertService.replay(12L));
        assertEquals(409, concurrentConflict.getCode());

        // Broker 投递失败时异常向外抛出（供 @Transactional 整体回滚）
        when(dlqAlertLogMapper.update(isNull(), any())).thenReturn(1);
        when(sendRecordMapper.update(isNull(), any())).thenReturn(1);
        doThrow(new IllegalStateException("Broker down"))
                .when(messageProducer).sendSync(eq("TOPIC_MSG_HIGH"), eq("EMAIL"), eq("DLQ-REPLAY-002"), eq(json));
        assertThrows(IllegalStateException.class, () -> dlqAlertService.replay(12L));
    }

    @Test
    void shouldHandleIgnoreIdempotencyAndConflictRules() {
        // null -> 400
        BizException badArg = assertThrows(BizException.class, () -> dlqAlertService.ignore(null));
        assertEquals(400, badArg.getCode());

        // 不存在 -> 404
        when(dlqAlertLogMapper.selectById(88L)).thenReturn(null);
        BizException notFound = assertThrows(BizException.class, () -> dlqAlertService.ignore(88L));
        assertEquals(404, notFound.getCode());

        // 已重放 -> 409
        DlqAlertLog replayed = new DlqAlertLog();
        replayed.setId(89L);
        replayed.setHandleStatus(DlqAlertLog.HANDLE_REPLAYED);
        when(dlqAlertLogMapper.selectById(89L)).thenReturn(replayed);
        BizException conflict = assertThrows(BizException.class, () -> dlqAlertService.ignore(89L));
        assertEquals(409, conflict.getCode());

        // 已忽略 -> 幂等直接返回不写 DB
        DlqAlertLog ignored = new DlqAlertLog();
        ignored.setId(90L);
        ignored.setHandleStatus(DlqAlertLog.HANDLE_IGNORED);
        when(dlqAlertLogMapper.selectById(90L)).thenReturn(ignored);
        assertSame(ignored, dlqAlertService.ignore(90L));
        verify(dlqAlertLogMapper, never()).update(isNull(), any());

        // 待处理 -> 正常改为已忽略
        DlqAlertLog pending = new DlqAlertLog();
        pending.setId(91L);
        pending.setHandleStatus(DlqAlertLog.HANDLE_PENDING);
        DlqAlertLog afterIgnore = new DlqAlertLog();
        afterIgnore.setId(91L);
        afterIgnore.setHandleStatus(DlqAlertLog.HANDLE_IGNORED);
        when(dlqAlertLogMapper.selectById(91L)).thenReturn(pending, afterIgnore);
        when(dlqAlertLogMapper.update(isNull(), any())).thenReturn(1);

        DlqAlertLog result = dlqAlertService.ignore(91L);
        assertEquals(DlqAlertLog.HANDLE_IGNORED, result.getHandleStatus());
    }

    @Test
    @SuppressWarnings("unchecked")
    void shouldClampInvalidPaginationParameters() {
        when(dlqAlertLogMapper.selectPage(any(Page.class), any())).thenAnswer(inv -> inv.getArgument(0));

        Page<DlqAlertLog> page = dlqAlertService.pageAlerts(DlqAlertLog.HANDLE_PENDING, 0, 999);
        assertEquals(1L, page.getCurrent());
        assertEquals(100L, page.getSize());
    }

    private MessageExt buildMessageExt(String msgId, String body, int reconsumeTimes) {
        MessageExt ext = new MessageExt();
        ext.setMsgId(msgId);
        ext.setBody(body.getBytes(StandardCharsets.UTF_8));
        ext.setReconsumeTimes(reconsumeTimes);
        return ext;
    }
}
