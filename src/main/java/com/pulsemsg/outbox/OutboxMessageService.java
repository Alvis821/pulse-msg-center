package com.pulsemsg.outbox;

import com.baomidou.mybatisplus.core.conditions.update.LambdaUpdateWrapper;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.pulsemsg.common.enums.ChannelType;
import com.pulsemsg.entity.LocalMessage;
import com.pulsemsg.entity.SendRecord;
import com.pulsemsg.entity.SendTask;
import com.pulsemsg.mapper.LocalMessageMapper;
import com.pulsemsg.mapper.SendRecordMapper;
import com.pulsemsg.mapper.SendTaskMapper;
import com.pulsemsg.mq.MessageProducer;
import com.pulsemsg.mq.MqMessagePayload;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

import static com.pulsemsg.entity.LocalMessage.*;

/**
 * Outbox 本地消息表核心服务（解决“写 MySQL 业务表 + 发 RocketMQ”双写原子性问题）。
 *
 * <p>核心机制：
 * 1. 同一个 @Transactional 本地事务内同时写 send_task、send_record 与 local_message(PENDING)；
 * 2. 借助 TransactionSynchronizationManager.registerSynchronization 在事务真正 commit 之后，
 *    异步尝试投递 MQ（避免事务回滚产生幽灵消息）；
 * 3. 若实时投递失败、队列满降级或刚提交事务应用即宕机，由 OutboxRelayScheduler 在最大重试次数（5 次）内按指数退避扫表补发，
 *    连续失败超限后置为 DEAD(2) 并打印 error 告警等待人工介入。
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class OutboxMessageService {

    /** 单条本地消息最大重试投递次数，超过后置为 DEAD(2) 等待人工介入 */
    public static final int MAX_RETRY_COUNT = 5;

    /** 指数退避基数（秒）：第 k 次失败后延迟 5 * 2^(k-1) 秒（5s/10s/20s/40s） */
    private static final long BASE_BACKOFF_SECONDS = 5L;

    /** afterCommit 队列打满告警日志最小打印间隔（5 秒时间窗限频，防刷盘且避免取模跳号） */
    static final long DROP_WARN_INTERVAL_MS = 5_000L;

    private final SendTaskMapper sendTaskMapper;
    private final SendRecordMapper sendRecordMapper;
    private final LocalMessageMapper localMessageMapper;
    private final MessageProducer messageProducer;
    private final ObjectMapper objectMapper;

    /** afterCommit 队列打满降级交由定时扫表兜底的累计次数 */
    private final LongAdder afterCommitDroppedCount = new LongAdder();

    /** 上次打印队列打满告警日志的时间戳（毫秒），通过 CAS 实现并发安全的时间窗限频 */
    private final AtomicLong lastDropWarnTimeMs = new AtomicLong(0L);

    private final AtomicInteger afterCommitThreadSeq = new AtomicInteger(1);

    /**
     * 事务提交后实时异步投递 MQ 的有界线程池（核心 8 / 最大 16 / 队列 4000）。
     * 队列满时放弃本次实时内存投递，累加监控计数并按 5 秒时间窗限频打 warn 日志；
     * 因为记录已落库 local_message(PENDING)，后台 OutboxRelayScheduler 会在最大重试次数（5 次）内扫表补发，
     * 连续失败超限后置为 DEAD(2) 并打 error 告警转人工介入，避免实时投递反压阻塞主接口。
     */
    private final ThreadPoolExecutor afterCommitExecutor = new ThreadPoolExecutor(
            8, 16, 60L, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(4000),
            r -> {
                Thread t = new Thread(r, "outbox-after-commit-" + afterCommitThreadSeq.getAndIncrement());
                t.setDaemon(false);
                return t;
            },
            (r, executor) -> {
                afterCommitDroppedCount.increment();
                if (tryAcquireDropWarnWindow(System.currentTimeMillis())) {
                    log.warn("Outbox afterCommit 异步投递队列已满，实时任务已转交扫表补偿: totalDropped={}, queueSize={}",
                            afterCommitDroppedCount.sum(), executor.getQueue().size());
                }
            }
    );

    /**
     * 通过 AtomicLong CAS 判断当前时间是否进入新的 5 秒告警日志窗口，避免高并发下取模跳号或重复刷屏。
     *
     * @param nowMs 当前毫秒时间戳
     * @return 获得本窗口打印权限返回 true，否则返回 false
     */
    boolean tryAcquireDropWarnWindow(long nowMs) {
        long prev = lastDropWarnTimeMs.get();
        if (prev != 0L && nowMs - prev < DROP_WARN_INTERVAL_MS) {
            return false;
        }
        return lastDropWarnTimeMs.compareAndSet(prev, nowMs);
    }

    /**
     * 获取 afterCommit 实时投递因队列打满转交扫表补偿的累计次数。
     *
     * @return 累计降级转交扫表次数
     */
    public long getAfterCommitDroppedCount() {
        return afterCommitDroppedCount.sum();
    }

    /**
     * 汇总 Outbox afterCommit 异步投递线程池的运行状态与降级计数，供监控接口暴露可观测指标。
     *
     * @return Outbox 异步投递线程池监控指标 Map
     */
    public Map<String, Object> getAfterCommitPoolMetrics() {
        Map<String, Object> metrics = new LinkedHashMap<>();
        metrics.put("poolName", "outbox-after-commit");
        metrics.put("corePoolSize", afterCommitExecutor.getCorePoolSize());
        metrics.put("maxPoolSize", afterCommitExecutor.getMaximumPoolSize());
        metrics.put("activeCount", afterCommitExecutor.getActiveCount());
        metrics.put("poolSize", afterCommitExecutor.getPoolSize());
        metrics.put("queueSize", afterCommitExecutor.getQueue().size());
        metrics.put("queueRemainingCapacity", afterCommitExecutor.getQueue().remainingCapacity());
        metrics.put("completedTaskCount", afterCommitExecutor.getCompletedTaskCount());
        metrics.put("afterCommitDroppedCount", getAfterCommitDroppedCount());
        metrics.put("shutdown", afterCommitExecutor.isShutdown());
        return metrics;
    }

    @PreDestroy
    public void shutdown() {
        afterCommitExecutor.shutdown();
        try {
            if (!afterCommitExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                log.warn("Outbox afterCommit 线程池 5s 内未完全排空，强制停止，剩余任务由扫表补偿兜底");
                afterCommitExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            afterCommitExecutor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    /**
     * 单事务写入主任务、全部发送明细与待投递 Outbox 本地消息，并注册事务提交后异步投递回调。
     *
     * <p>主要处理流程：
     * 1. 插入 sendTask（拿到自增 taskId）；
     * 2. 遍历 allRecords：设置 taskId 并逐条插入 send_record（包含 BLOCKED 拦截与 INIT 待发记录）；
     * 3. 遍历 passedRecords（仅通过责任链放行的 INIT 记录）：
     *    a. 调用 buildLocalMessage(record, sendTask.getPriority()) 构造 PENDING 状态的 LocalMessage；
     *    b. 插入 local_message 表并收集到 pendingList；
     * 4. 若 pendingList 非空且当前处于活跃事务（TransactionSynchronizationManager.isActualTransactionActive()）：
     *    注册 TransactionSynchronization，在 afterCommit() 中将每条消息提交到 afterCommitExecutor 异步调用 relaySingle(msg)。
     *
     * @param sendTask      待落库批次主任务
     * @param allRecords    本批次全部明细记录（含 BLOCKED 与 INIT）
     * @param passedRecords 通过责任链校验、需要异步发 MQ 的 INIT 记录
     */
    @Transactional(rollbackFor = Exception.class)
    public void saveAndScheduleDispatch(SendTask sendTask,
                                        List<SendRecord> allRecords,
                                        List<SendRecord> passedRecords) {
        sendTaskMapper.insert(sendTask);

        // 2. 写入全部发送明细（含 BLOCKED 拦截和 INIT 待发），统一绑定 taskId
        if (allRecords != null) {
            for (SendRecord record : allRecords) {
                record.setTaskId(sendTask.getId());
                sendRecordMapper.insert(record);
            }
        }

        List<LocalMessage> pendingList = new ArrayList<>();
        if (passedRecords != null) {
            for (SendRecord record : passedRecords) {
                // 兜底确保 taskId 已赋值（防止调用方传入的不是 allRecords 中的同一对象引用）
                record.setTaskId(sendTask.getId());
                LocalMessage localMsg = buildLocalMessage(record, sendTask.getPriority());
                localMessageMapper.insert(localMsg);
                pendingList.add(localMsg);
            }
        }
        if(pendingList.isEmpty()) return;

        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    for (LocalMessage msg : pendingList) {
                        afterCommitExecutor.execute(() -> relaySingle(msg));
                    }
                }
            });
        } else {
            // 防御兜底：如单元测试未走 Spring AOP 事务代理，直接异步触发（线上经过代理必走上面分支）
            log.warn("Outbox 未检测到活跃事务，直接触发异步投递，taskNo={}", sendTask.getTaskNo());
            for (LocalMessage msg : pendingList) {
                afterCommitExecutor.execute(() -> relaySingle(msg));
            }
        }

    }

    /**
     * 投递单条 Outbox 本地消息到 RocketMQ，并按成功/失败更新状态或计算指数退避时间。
     *
     * <p>本方法同时被 afterCommit 实时投递与 OutboxRelayScheduler 定时扫表补偿复用。
     *
     * <p>主要处理流程：
     * 1. 调用 messageProducer.sendSync(msg.getTopic(), msg.getTag(), msg.getBizMsgId(), msg.getPayload())；
     * 2. 发送成功：执行条件更新 UPDATE local_message SET status=1 WHERE id=? AND status=0，返回 true；
     * 3. 发送失败（catch Exception）：
     *    a. 计算 nextRetryCount = (msg.getRetryCount() == null ? 0 : msg.getRetryCount()) + 1；
     *    b. 若 nextRetryCount >= MAX_RETRY_COUNT：更新 status=2(DEAD)、retry_count=nextRetryCount，打印 error 日志；
     *    c. 否则计算退避秒数 delaySec = BASE_BACKOFF_SECONDS * (1L << (nextRetryCount - 1))，
     *       更新 retry_count=nextRetryCount、next_retry_time=now.plusSeconds(delaySec)，打印 warn 日志；
     *    d. 返回 false。
     *
     * @param msg 待投递的 PENDING 本地消息实体
     * @return 投递成功返回 true，失败返回 false
     */
    public boolean relaySingle(LocalMessage msg) {
        // 1. 空参防御
        if (msg == null) {
            return false;
        }
        try {
            // 2. 同步投递 RocketMQ，成功后通过条件乐观更新标记为 SENT(1)
            messageProducer.sendSync(msg.getTopic(), msg.getTag(), msg.getBizMsgId(), msg.getPayload());
            localMessageMapper.update(null, new LambdaUpdateWrapper<LocalMessage>()
                    .eq(LocalMessage::getId, msg.getId())
                    .eq(LocalMessage::getStatus, STATUS_PENDING)
                    .set(LocalMessage::getStatus, STATUS_SENT));
            return true;
        } catch (Exception e) {
            // 3. 投递失败：递增重试次数，达到上限标记 DEAD(2)，否则按指数退避推进下次补偿时间
            int retryCount = (msg.getRetryCount() == null ? 0 : msg.getRetryCount()) + 1;
            LambdaUpdateWrapper<LocalMessage> update = new LambdaUpdateWrapper<LocalMessage>()
                    .eq(LocalMessage::getId, msg.getId())
                    .eq(LocalMessage::getStatus, STATUS_PENDING)
                    .set(LocalMessage::getRetryCount, retryCount);

            if (retryCount >= MAX_RETRY_COUNT) {
                update.set(LocalMessage::getStatus, STATUS_DEAD);
                log.error("Outbox 投递达到最大重试次数已置为 DEAD, id={}, bizMsgId={}, retryCount={}, err={}",
                        msg.getId(), msg.getBizMsgId(), retryCount, e.getMessage());
            } else {
                long delaySec = BASE_BACKOFF_SECONDS * (1L << (retryCount - 1));
                update.set(LocalMessage::getNextRetryTime, LocalDateTime.now().plusSeconds(delaySec));
                log.warn("Outbox 投递失败将指数退避重试, id={}, bizMsgId={}, retryCount={}, delaySec={}s, err={}",
                        msg.getId(), msg.getBizMsgId(), retryCount, delaySec, e.getMessage());
            }

            // 4. 兜底保护更新状态动作，防止异常逃逸到异步线程池导致工作线程被销毁重建
            try {
                localMessageMapper.update(null, update);
            } catch (Exception dbEx) {
                log.error("Outbox 更新重试状态写库失败, id={}, bizMsgId={}", msg.getId(), msg.getBizMsgId(), dbEx);
            }
            return false;
        }
    }

    /**
     * 将放行的 SendRecord 转换为待落库的 LocalMessage(PENDING) 实体。
     *
     * <p>主要处理流程：
     * 1. 构造 MqMessagePayload（bizMsgId/taskId/templateCode/channelType/priority/receiver/renderedTitle/renderedContent）；
     * 2. 用 objectMapper.writeValueAsString(payload) 序列化为 JSON（失败抛 IllegalStateException 触发事务回滚）；
     * 3. 调用 messageProducer.resolveTopic(priority) 计算 Topic，ChannelType.fromCode(channelType).getTag() 获取 Tag；
     * 4. 组装 LocalMessage（status=STATUS_PENDING，retryCount=0，nextRetryTime=LocalDateTime.now().plusSeconds(10)）。
     *
     * <p>说明：初始 nextRetryTime 设为 10 秒后，避免刚落库还没等 afterCommit 发完就被定时扫表任务抢着重复扫走。
     *
     * @param record   已插入的 INIT 状态明细记录
     * @param priority 模板优先级（1-高优 2-普通）
     * @return 待插入的 LocalMessage 实体
     */
    private LocalMessage buildLocalMessage(SendRecord record, Integer priority) {
        // 1. 组装精简 MQ 消息载荷
        MqMessagePayload payload = MqMessagePayload.builder()
                .bizMsgId(record.getBizMsgId())
                .taskId(record.getTaskId())
                .templateCode(record.getTemplateCode())
                .channelType(record.getChannelType())
                .priority(priority)
                .receiver(record.getReceiver())
                .renderedTitle(record.getRenderedTitle())
                .renderedContent(record.getRenderedContent())
                .build();

        // 2. 序列化为 JSON（失败抛非受检异常触发外层 @Transactional 回滚）
        String jsonPayload;
        try {
            jsonPayload = objectMapper.writeValueAsString(payload);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("序列化 Outbox 消息体失败, bizMsgId=" + record.getBizMsgId(), e);
        }

        // 3. 按优先级与渠道类型计算目标 Topic 与 Tag，并预留 10s 缓冲避免与 afterCommit 撞车
        String topic = messageProducer.resolveTopic(priority);
        String tag = ChannelType.fromCode(record.getChannelType()).getTag();

        LocalMessage localMsg = new LocalMessage();
        localMsg.setBizMsgId(record.getBizMsgId());
        localMsg.setTopic(topic);
        localMsg.setTag(tag);
        localMsg.setPayload(jsonPayload);
        localMsg.setStatus(STATUS_PENDING);
        localMsg.setRetryCount(0);
        localMsg.setNextRetryTime(LocalDateTime.now().plusSeconds(10));
        return localMsg;
    }
}
