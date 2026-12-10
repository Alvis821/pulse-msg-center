package com.pulsemsg.outbox;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.pulsemsg.common.enums.RecordStatus;
import com.pulsemsg.entity.LocalMessage;
import com.pulsemsg.entity.SendRecord;
import com.pulsemsg.entity.SendTask;
import com.pulsemsg.mapper.LocalMessageMapper;
import com.pulsemsg.mapper.SendRecordMapper;
import com.pulsemsg.mapper.SendTaskMapper;
import com.pulsemsg.mq.MessageProducer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Day 8 Outbox 本地消息表 + 扫表补偿 + RocketMQ 真实链路集成测试。
 *
 * <p>直连本地 Docker MySQL 8 + Redis 7 + RocketMQ 5.1.4，验证：
 * 1. 优先级双 Topic 路由与 null 防拆箱；
 * 2. 单事务落三表 + afterCommit 异步发送至真实 RocketMQ 并标记 SENT(1)；
 * 3. 事务回滚时三表全回滚、绝不触发 afterCommit 幽灵消息；
 * 4. 模拟宕机残留到期 PENDING 记录，被 OutboxRelayScheduler 扫表补发并干净释放分布式锁；
 * 5. 连续投递失败按指数退避推进 next_retry_time，达上限 5 次置为 DEAD(2)。
 */
@SpringBootTest
class OutboxIntegrationTest {

    @Autowired
    private MessageProducer messageProducer;

    @Autowired
    private OutboxMessageService outboxMessageService;

    @Autowired
    private OutboxRelayScheduler outboxRelayScheduler;

    @Autowired
    private SendTaskMapper sendTaskMapper;

    @Autowired
    private SendRecordMapper sendRecordMapper;

    @Autowired
    private LocalMessageMapper localMessageMapper;

    @Autowired
    private StringRedisTemplate stringRedisTemplate;

    private String uid() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 12);
    }

    private SendTask newTask(String taskNo, int priority, int total) {
        SendTask task = new SendTask();
        task.setTaskNo(taskNo);
        task.setTemplateCode("AUTH_LOGIN_CODE");
        task.setChannelType(1);
        task.setPriority(priority);
        task.setTotalCount(total);
        task.setSuccessCount(0);
        task.setFailCount(0);
        task.setStatus(1);
        task.setCreatedBy("day8-test");
        return task;
    }

    private SendRecord newRecord(String bizMsgId, String receiver, int status) {
        SendRecord r = new SendRecord();
        r.setBizMsgId(bizMsgId);
        r.setTemplateCode("AUTH_LOGIN_CODE");
        r.setChannelType(1);
        r.setReceiver(receiver);
        r.setRenderedTitle("");
        r.setRenderedContent("【PulseMsg】验证码 666888");
        r.setStatus(status);
        r.setRetryCount(0);
        r.setFailReason(status == RecordStatus.BLOCKED.getCode() ? "命中黑名单" : "");
        return r;
    }

    @Test
    void o1_shouldResolveTopicByPrioritySafely() {
        assertEquals("TOPIC_MSG_HIGH", messageProducer.resolveTopic(1));
        assertEquals("TOPIC_MSG_NORMAL", messageProducer.resolveTopic(2));
        assertEquals("TOPIC_MSG_NORMAL", messageProducer.resolveTopic(null));
    }

    @Test
    void o2_shouldCommitAndDispatchToRealRocketMqAfterCommit() throws InterruptedException {
        String suffix = uid();
        String taskNo = "TASK_D8_" + suffix;
        String passBizId = "MSG_PASS_" + suffix;
        String blockBizId = "MSG_BLK_" + suffix;

        SendTask task = newTask(taskNo, 1, 2);
        SendRecord passed = newRecord(passBizId, "13911112222", RecordStatus.INIT.getCode());
        SendRecord blocked = newRecord(blockBizId, "13800000000", RecordStatus.BLOCKED.getCode());

        try {
            outboxMessageService.saveAndScheduleDispatch(task, List.of(passed, blocked), List.of(passed));

            // 1. 仅放行记录写入 local_message，拦截记录绝不入 Outbox
            assertNull(localMessageMapper.selectOne(
                    Wrappers.<LocalMessage>lambdaQuery().eq(LocalMessage::getBizMsgId, blockBizId)));

            // 2. 等待 afterCommit 异步投递真 RocketMQ 并更新状态为 SENT(1)（最多等 5 秒）
            LocalMessage localMsg = null;
            for (int i = 0; i < 50; i++) {
                localMsg = localMessageMapper.selectOne(
                        Wrappers.<LocalMessage>lambdaQuery().eq(LocalMessage::getBizMsgId, passBizId));
                if (localMsg != null && Integer.valueOf(LocalMessage.STATUS_SENT).equals(localMsg.getStatus())) {
                    break;
                }
                Thread.sleep(100);
            }
            assertNotNull(localMsg);
            assertEquals("TOPIC_MSG_HIGH", localMsg.getTopic());
            assertEquals("SMS", localMsg.getTag());
            assertEquals(LocalMessage.STATUS_SENT, localMsg.getStatus(), "afterCommit 应已将消息发往真 RocketMQ 并标为 SENT");
        } finally {
            localMessageMapper.delete(Wrappers.<LocalMessage>lambdaQuery().eq(LocalMessage::getBizMsgId, passBizId));
            sendRecordMapper.delete(Wrappers.<SendRecord>lambdaQuery().in(SendRecord::getBizMsgId, List.of(passBizId, blockBizId)));
            sendTaskMapper.delete(Wrappers.<SendTask>lambdaQuery().eq(SendTask::getTaskNo, taskNo));
        }
    }

    @Test
    void o3_shouldRollbackAllTablesAndNotSendOnTransactionFailure() {
        String suffix = uid();
        String taskNo = "TASK_RB_" + suffix;
        String dupBizId = "MSG_DUP_" + suffix;

        SendTask task = newTask(taskNo, 1, 2);
        // 故意塞两条相同 bizMsgId，第二条触发 send_record 唯一键冲突导致整个事务回滚
        SendRecord r1 = newRecord(dupBizId, "13911110001", RecordStatus.INIT.getCode());
        SendRecord r2 = newRecord(dupBizId, "13911110002", RecordStatus.INIT.getCode());

        try {
            assertThrows(DuplicateKeyException.class, () ->
                    outboxMessageService.saveAndScheduleDispatch(task, List.of(r1, r2), List.of(r1)));

            // 三张表必须 100% 原子回滚，无任何残留记录
            assertNull(sendTaskMapper.selectOne(
                    Wrappers.<SendTask>lambdaQuery().eq(SendTask::getTaskNo, taskNo)));
            assertEquals(0L, sendRecordMapper.selectCount(
                    Wrappers.<SendRecord>lambdaQuery().eq(SendRecord::getBizMsgId, dupBizId)));
            assertEquals(0L, localMessageMapper.selectCount(
                    Wrappers.<LocalMessage>lambdaQuery().eq(LocalMessage::getBizMsgId, dupBizId)));
        } finally {
            localMessageMapper.delete(Wrappers.<LocalMessage>lambdaQuery().eq(LocalMessage::getBizMsgId, dupBizId));
            sendRecordMapper.delete(Wrappers.<SendRecord>lambdaQuery().eq(SendRecord::getBizMsgId, dupBizId));
            sendTaskMapper.delete(Wrappers.<SendTask>lambdaQuery().eq(SendTask::getTaskNo, taskNo));
        }
    }

    @Test
    void o4_shouldRelayExpiredPendingMessageViaSchedulerAndReleaseLock() {
        String bizId = "MSG_RELAY_" + uid();
        LocalMessage msg = new LocalMessage();
        msg.setBizMsgId(bizId);
        msg.setTopic("TOPIC_MSG_NORMAL");
        msg.setTag("SMS");
        msg.setPayload("{\"bizMsgId\":\"" + bizId + "\",\"receiver\":\"13922223333\",\"renderedContent\":\"补偿测试\"}");
        msg.setStatus(LocalMessage.STATUS_PENDING);
        msg.setRetryCount(0);
        // 模拟宕机残留：nextRetryTime 早已到期
        msg.setNextRetryTime(LocalDateTime.now().minusSeconds(10));

        try {
            localMessageMapper.insert(msg);

            // 主动触发扫表补偿调度器
            outboxRelayScheduler.relayPendingMessages();

            LocalMessage updated = localMessageMapper.selectById(msg.getId());
            assertNotNull(updated);
            assertEquals(LocalMessage.STATUS_SENT, updated.getStatus(), "到期 PENDING 消息应被扫表捞起发往真 RocketMQ 并标为 SENT");
            assertFalse(Boolean.TRUE.equals(stringRedisTemplate.hasKey("pulse:outbox:relay:lock")),
                    "扫表结束后分布式锁必须干净释放");
        } finally {
            localMessageMapper.deleteById(msg.getId());
        }
    }

    @Test
    void o5_shouldApplyExponentialBackoffAndMarkDeadAfterMaxRetries() {
        String bizId = "MSG_DEAD_" + uid();
        LocalMessage msg = new LocalMessage();
        msg.setBizMsgId(bizId);
        // 故意设非法空 topic，确保 sendSync 必败以验证指数退避与 DEAD 状态机
        msg.setTopic("");
        msg.setTag("SMS");
        msg.setPayload("{\"bizMsgId\":\"" + bizId + "\"}");
        msg.setStatus(LocalMessage.STATUS_PENDING);
        msg.setRetryCount(0);
        // 设到 5 分钟后避免被后台 @Scheduled 并发干扰
        msg.setNextRetryTime(LocalDateTime.now().plusMinutes(5));

        try {
            localMessageMapper.insert(msg);

            LocalDateTime prevNextRetry = LocalDateTime.now();
            for (int attempt = 1; attempt <= OutboxMessageService.MAX_RETRY_COUNT; attempt++) {
                LocalMessage current = localMessageMapper.selectById(msg.getId());
                boolean ok = outboxMessageService.relaySingle(current);
                assertFalse(ok);

                LocalMessage after = localMessageMapper.selectById(msg.getId());
                assertEquals(attempt, after.getRetryCount());
                if (attempt < OutboxMessageService.MAX_RETRY_COUNT) {
                    assertEquals(LocalMessage.STATUS_PENDING, after.getStatus());
                    assertTrue(after.getNextRetryTime().isAfter(prevNextRetry),
                            "第 " + attempt + " 次失败后 nextRetryTime 应严格向后指数退避");
                    prevNextRetry = after.getNextRetryTime();
                } else {
                    assertEquals(LocalMessage.STATUS_DEAD, after.getStatus(),
                            "达到 MAX_RETRY_COUNT(5) 后必须置为 DEAD(2)");
                }
            }
        } finally {
            localMessageMapper.deleteById(msg.getId());
        }
    }
}
