package com.pulsemsg.service;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.pulsemsg.cache.TemplateCacheService;
import com.pulsemsg.chain.FilterChainExecutor;
import com.pulsemsg.chain.FilterContext;
import com.pulsemsg.channel.ChannelSenderFactory;
import com.pulsemsg.common.BizException;
import com.pulsemsg.common.enums.RecordStatus;
import com.pulsemsg.dto.MessageBatchSendReq;
import com.pulsemsg.dto.MessageSendReq;
import com.pulsemsg.dto.MessageSendResp;
import com.pulsemsg.entity.MsgTemplate;
import com.pulsemsg.entity.SendRecord;
import com.pulsemsg.entity.SendTask;
import com.pulsemsg.mapper.SendRecordMapper;
import com.pulsemsg.mapper.SendTaskMapper;
import com.pulsemsg.mq.MqMessagePayload;
import com.pulsemsg.outbox.OutboxMessageService;
import com.pulsemsg.ratelimit.RedisLuaRateLimiter;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

/**
 * 消息发送与查询核心业务实现（支持 V2 异步削峰与 V1 同步直发双模式切换）。
 *
 * <p>统一串联多级缓存模板加载、前置责任链安检（参数渲染 / 黑名单敏感词 / Redis ZSet+Lua 滑动窗口频控）、
 * V2 Outbox 单事务落三表与 afterCommit 异步投递 RocketMQ（或 V1 同步多渠道策略直发），并在写库异常回滚时执行频控配额 ZREM 补偿。
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class MessageSendServiceImpl implements MessageSendService {

    private final TemplateCacheService templateCacheService;
    private final FilterChainExecutor filterChainExecutor;
    private final SendTaskMapper sendTaskMapper;
    private final SendRecordMapper sendRecordMapper;
    private final OutboxMessageService outboxMessageService;
    private final ChannelSenderFactory channelSenderFactory;
    private final RedisLuaRateLimiter redisLuaRateLimiter;

    @Value("${pulse.send.async-enabled:true}")
    private boolean asyncEnabled;

    /**
     * 单条消息发送（默认走 V2 Outbox 异步削峰，关闭异步开关时走 V1 同步直发）。
     *
     * <p>主要处理流程：
     * 1. 通过 templateCacheService.getByCode(req.getTemplateCode()) 从多级缓存加载模板（不存在自动抛 404）；
     * 2. 若 asyncEnabled 为 true，委托 acceptAsyncV2 走责任链与 Outbox 单事务异步受理路径并立即返回；
     * 3. 否则走 V1 同步路径：创建并插入 send_task 主任务记录（totalCount=1，status=1 执行中，taskNo 用 UUID 简写生成）；
     * 4. 构造 FilterContext 并执行 filterChainExecutor.execute(ctx)；
     * 5. 构造 SendRecord（bizMsgId 优先取 req.getBizMsgId()，否则自动生成）：
     *    a. 若 ctx.isBlocked() 为 true：状态置为 BLOCKED(3)、记录 failReason，落库后跳过下游调用；
     *    b. 若放行：先按 INIT(0) 落库，再调 dispatchSyncV1(record) 同步发往下游并更新最终状态；
     * 6. 更新 send_task 的 successCount、failCount 与最终 status（全成功=2，存在失败或拦截=3），组装 MessageSendResp 返回。
     *
     * @param req 单条发送请求
     * @return 发送回执与明细
     */
    @Override
    public MessageSendResp sendSingle(MessageSendReq req) {
        // 1. 走 Caffeine L1 + Redis L2 多级缓存查模板（不存在自动抛 404），并归一化接收人去除首尾空白
        MsgTemplate template = templateCacheService.getByCode(req.getTemplateCode());
        String receiver = normalizeReceiver(req.getReceiver());

        // V2 异步模式：过责任链 -> Outbox 单事务落三表 -> afterCommit 异步投递 MQ，主接口毫秒级返回
        if (asyncEnabled) {
            return acceptAsyncV2(template, List.of(receiver), req.getParams(), req.getBizMsgId(), req.getCreatedBy());
        }

        // 2. 创建并插入批次主任务 send_task（status=1 执行中）
        String taskNo = "TASK-" + UUID.randomUUID().toString().replace("-", "").substring(0, 16);
        SendTask task = new SendTask();
        task.setTaskNo(taskNo);
        task.setTemplateCode(template.getTemplateCode());
        task.setChannelType(template.getChannelType());
        task.setPriority(template.getPriority());
        task.setTotalCount(1);
        task.setSuccessCount(0);
        task.setFailCount(0);
        task.setStatus(1);
        task.setCreatedBy(StringUtils.hasText(req.getCreatedBy()) ? req.getCreatedBy() : "system");
        sendTaskMapper.insert(task);

        // 3. 构造上下文，过责任链（参数校验渲染 -> 黑名单/敏感词 -> Redis ZSet+Lua 频控）
        String rateLimitMember = System.currentTimeMillis() + ":" + UUID.randomUUID();
        FilterContext ctx = FilterContext.builder()
                .template(template)
                .receiver(receiver)
                .params(req.getParams())
                .rateLimitMember(rateLimitMember)
                .build();
        filterChainExecutor.execute(ctx);

        // 4. 构造单条发送明细 send_record（注意 NOT NULL 列全部做好空串兜底）
        String bizMsgId = StringUtils.hasText(req.getBizMsgId())
                ? req.getBizMsgId().trim()
                : "MSG-" + UUID.randomUUID().toString().replace("-", "").substring(0, 16);

        SendRecord record = new SendRecord();
        record.setBizMsgId(bizMsgId);
        record.setTaskId(task.getId());
        record.setTemplateCode(template.getTemplateCode());
        record.setChannelType(template.getChannelType());
        record.setReceiver(receiver);
        record.setRenderedTitle(ctx.getRenderedTitle() != null ? ctx.getRenderedTitle() : "");
        record.setRenderedContent(ctx.getRenderedContent() != null ? ctx.getRenderedContent() : "");
        record.setRetryCount(0);

        int successCount = 0;
        int failCount = 0;
        int blockedCount = 0;

        if (ctx.isBlocked()) {
            // 4.a 被责任链拦截：直接按 BLOCKED(3) 落库，不调用下游短信网关
            record.setStatus(RecordStatus.BLOCKED.getCode());
            record.setFailReason(truncateReason(ctx.getBlockReason()));
            sendRecordMapper.insert(record);
            blockedCount = 1;
        } else {
            // 4.b 校验放行：先按 INIT(0) 落库（若唯一键冲突或写库失败则回补 Redis 频控额度），再同步直发下游并更新最终状态
            record.setStatus(RecordStatus.INIT.getCode());
            record.setFailReason("");
            try {
                sendRecordMapper.insert(record);
            } catch (RuntimeException e) {
                if (ctx.isRateLimitAcquired()) {
                    redisLuaRateLimiter.releaseUserQuota(template.getTemplateCode(), receiver, ctx.getRateLimitMember());
                }
                throw e;
            }
            boolean ok = dispatchSyncV1(record);
            if (ok) {
                successCount = 1;
            } else {
                failCount = 1;
            }
        }

        // 5. 回写 send_task 最终统计数与任务状态（2-全部成功，3-存在失败或拦截）
        task.setSuccessCount(successCount);
        task.setFailCount(failCount + blockedCount);
        task.setStatus(successCount == 1 ? 2 : 3);
        sendTaskMapper.updateById(task);

        // 6. 组装返回体
        MessageSendResp.RecordResult item = MessageSendResp.RecordResult.builder()
                .bizMsgId(record.getBizMsgId())
                .receiver(record.getReceiver())
                .status(record.getStatus())
                .failReason(record.getFailReason())
                .build();

        return MessageSendResp.builder()
                .taskNo(task.getTaskNo())
                .taskId(task.getId())
                .totalCount(1)
                .successCount(successCount)
                .failCount(failCount)
                .blockedCount(blockedCount)
                .results(List.of(item))
                .build();
    }

    /**
     * 批量群发消息（默认走 V2 Outbox 异步批量受理，关闭异步开关时走 V1 同步逐条直发）。
     *
     * <p>主要处理流程：
     * 1. 从多级缓存加载模板，创建并插入 send_task（totalCount = req.getReceivers().size()，status = 1）；
     * 2. 循环遍历每个 receiver（单条被责任链拦截或下游失败均不得中断整批循环）：
     *    a. 构造 FilterContext 执行责任链；
     *    b. 被拦截则写 send_record(BLOCKED)，blockedCount++；
     *    c. 放行则写 send_record(INIT)，调 dispatchSyncV1 同步发送并累加 successCount / failCount；
     * 3. 回写 send_task 最终统计数（failCount = 下游失败数 + 拦截数）与状态（2-已完成 / 3-部分失败）；
     * 4. 返回 MessageSendResp 汇总及逐条 RecordResult 明细。
     *
     * @param req 批量群发请求
     * @return 批次汇总与逐条结果明细
     */
    @Override
    public MessageSendResp sendBatch(MessageBatchSendReq req) {
        // 1. 走多级缓存查模板，创建批次主任务 send_task
        MsgTemplate template = templateCacheService.getByCode(req.getTemplateCode());

        List<String> receivers = req.getReceivers() == null ? List.of() : req.getReceivers();
        if (asyncEnabled) {
            return acceptAsyncV2(template, receivers, req.getParams(), null, req.getCreatedBy());
        }
        int totalCount = receivers.size();

        String taskNo = "TASK-" + UUID.randomUUID().toString().replace("-", "").substring(0, 16);
        SendTask task = new SendTask();
        task.setTaskNo(taskNo);
        task.setTemplateCode(template.getTemplateCode());
        task.setChannelType(template.getChannelType());
        task.setPriority(template.getPriority());
        task.setTotalCount(totalCount);
        task.setSuccessCount(0);
        task.setFailCount(0);
        task.setStatus(1);
        task.setCreatedBy(StringUtils.hasText(req.getCreatedBy()) ? req.getCreatedBy() : "system");
        sendTaskMapper.insert(task);

        int successCount = 0;
        int failCount = 0;
        int blockedCount = 0;
        List<MessageSendResp.RecordResult> results = new ArrayList<>(totalCount);

        // 2. 循环遍历每个 receiver（单条拦截或下游失败均不中断整批）
        for (String rawReceiver : receivers) {
            String receiver = normalizeReceiver(rawReceiver);
            SendRecord record = new SendRecord();
            record.setBizMsgId("MSG-" + UUID.randomUUID().toString().replace("-", "").substring(0, 16));
            record.setTaskId(task.getId());
            record.setTemplateCode(template.getTemplateCode());
            record.setChannelType(template.getChannelType());
            record.setReceiver(receiver);
            record.setRenderedTitle("");
            record.setRenderedContent("");
            record.setRetryCount(0);
            record.setFailReason("");

            FilterContext ctx = null;
            try {
                // 2.a 构造上下文并过责任链（预生成唯一 member，以便写库失败时回补频控额度）
                String rateLimitMember = System.currentTimeMillis() + ":" + UUID.randomUUID();
                ctx = FilterContext.builder()
                        .template(template)
                        .receiver(receiver)
                        .params(req.getParams())
                        .rateLimitMember(rateLimitMember)
                        .build();
                filterChainExecutor.execute(ctx);

                record.setRenderedTitle(ctx.getRenderedTitle() != null ? ctx.getRenderedTitle() : "");
                record.setRenderedContent(ctx.getRenderedContent() != null ? ctx.getRenderedContent() : "");

                if (ctx.isBlocked()) {
                    // 2.b 被拦截：BLOCKED(3) 落库，不调用下游
                    record.setStatus(RecordStatus.BLOCKED.getCode());
                    record.setFailReason(truncateReason(ctx.getBlockReason()));
                    sendRecordMapper.insert(record);
                    blockedCount++;
                } else {
                    // 2.c 放行：INIT(0) 落库后同步直发，由 dispatchSyncV1 回写最终状态
                    record.setStatus(RecordStatus.INIT.getCode());
                    sendRecordMapper.insert(record);
                    boolean ok = dispatchSyncV1(record);
                    if (ok) {
                        successCount++;
                    } else {
                        failCount++;
                    }
                }
            } catch (Exception e) {
                // 单条异常兜底：若尚未落库且已扣频控额度，先尽力回补 Redis ZSet 配额，再写失败状态不中断整批
                if (record.getId() == null && ctx != null && ctx.isRateLimitAcquired()) {
                    redisLuaRateLimiter.releaseUserQuota(template.getTemplateCode(), receiver, ctx.getRateLimitMember());
                }
                log.warn("批量发送单条异常, taskNo={}, receiver={}, err={}", taskNo, receiver, e.getMessage());
                record.setStatus(RecordStatus.FAILED.getCode());
                record.setFailReason(truncateReason("send error: " + e.getMessage()));
                try {
                    if (record.getId() == null) sendRecordMapper.insert(record);
                    else sendRecordMapper.updateById(record);
                } catch (Exception dbEx) {
                    log.error("单条异常兜底落库失败, bizMsgId={}", record.getBizMsgId(), dbEx);
                }
                failCount++;
            }

            results.add(MessageSendResp.RecordResult.builder()
                    .bizMsgId(record.getBizMsgId())
                    .receiver(record.getReceiver())
                    .status(record.getStatus())
                    .failReason(record.getFailReason())
                    .build());
        }

        // 3. 回写 send_task 最终统计数（failCount = 下游失败数 + 拦截数）与状态（2-全部完成，3-存在失败或拦截）
        task.setSuccessCount(successCount);
        task.setFailCount(failCount + blockedCount);
        task.setStatus((failCount + blockedCount) == 0 ? 2 : 3);
        sendTaskMapper.updateById(task);

        // 4. 组装批次汇总与逐条明细返回
        return MessageSendResp.builder()
                .taskNo(task.getTaskNo())
                .taskId(task.getId())
                .totalCount(totalCount)
                .successCount(successCount)
                .failCount(failCount)
                .blockedCount(blockedCount)
                .results(results)
                .build();
    }

    /**
     * 按批次编号查询发送主任务（走唯一索引 uk_task_no）。
     *
     * <p>主要处理流程：
     * 1. 使用 LambdaQueryWrapper 按 taskNo 精确查询 send_task；
     * 2. 查询为 null 时抛出 BizException(404, "发送任务不存在: " + taskNo)。
     *
     * @param taskNo 批次任务编号
     * @return 主任务实体
     */
    @Override
    public SendTask getTaskByNo(String taskNo) {
        // 按唯一索引 uk_task_no 精确查询，不存在抛 404 交由全局异常处理
        SendTask task = sendTaskMapper.selectOne(
                Wrappers.<SendTask>lambdaQuery()
                        .eq(SendTask::getTaskNo, taskNo)
        );
        if (task == null) {
            throw new BizException(404, "发送任务不存在: " + taskNo);
        }
        return task;
    }

    /**
     * 分页条件查询发送明细记录。
     *
     * <p>主要处理流程：
     * 1. 防御性限制分页参数：safePageNum >= 1，safePageSize 限制在 1~100；
     * 2. 归一化 templateCode（去空白转大写）与 receiver（去首尾空白），动态拼装可选条件；
     * 3. 按联合索引最左前缀与排序列对齐 ORDER BY，避免无谓的 Using filesort：
     *    a. 按 receiver 或 templateCode(+status) 检索时，按 created_at DESC, id DESC 排序，
     *       直接命中 idx_receiver_created / idx_tpl_status_created 走 Backward index scan；
     *    b. 按 taskId(+status) 或全表检索时，按 id DESC 排序，命中 idx_task_status / PRIMARY；
     * 4. 调用 sendRecordMapper.selectPage 返回分页对象。
     *
     * @param taskId       可选主任务 ID
     * @param templateCode 可选模板编码
     * @param status       可选记录状态
     * @param receiver     可选接收人
     * @param pageNum      当前页码
     * @param pageSize     每页条数
     * @return 分页明细结果
     */
    @Override
    public Page<SendRecord> pageRecords(Long taskId,
                                        String templateCode,
                                        Integer status,
                                        String receiver,
                                        int pageNum,
                                        int pageSize) {
        // 1. 裁剪页码与页大小上限（最大 100，防恶意超大分页打爆内存）
        int safePageNum = Math.max(pageNum, 1);
        int safePageSize = Math.min(Math.max(pageSize, 1), 100);

        String normalizedTpl = StringUtils.hasText(templateCode)
                ? templateCode.trim().toUpperCase(Locale.ROOT)
                : null;
        String normalizedReceiver = StringUtils.hasText(receiver) ? receiver.trim() : null;

        // 2. 动态拼装筛选条件，并对齐对应二级索引的排序列以消除 Using filesort
        LambdaQueryWrapper<SendRecord> wrapper = Wrappers.<SendRecord>lambdaQuery()
                .eq(taskId != null, SendRecord::getTaskId, taskId)
                .eq(normalizedTpl != null, SendRecord::getTemplateCode, normalizedTpl)
                .eq(status != null, SendRecord::getStatus, status)
                .eq(normalizedReceiver != null, SendRecord::getReceiver, normalizedReceiver);

        boolean sortByCreatedAt = taskId == null
                && (normalizedReceiver != null || (normalizedTpl != null && status != null));
        if (sortByCreatedAt) {
            wrapper.orderByDesc(SendRecord::getCreatedAt).orderByDesc(SendRecord::getId);
        } else {
            wrapper.orderByDesc(SendRecord::getId);
        }

        Page<SendRecord> page = new Page<>(safePageNum, safePageSize);
        sendRecordMapper.selectPage(page, wrapper);
        return page;
    }

    /**
     * V1 同步模式通过多渠道策略工厂调用下游渠道（MockSMS / 真实 SMTP 邮件 / Webhook），并根据结果回写 send_record 状态。
     *
     * <p>主要处理流程：
     * 1. 将 SendRecord 组装为 MqMessagePayload（含 bizMsgId、taskId、channelType、receiver、渲染后标题与正文）；
     * 2. 通过 channelSenderFactory.getSender(record.getChannelType()).send(payload) 路由至对应渠道同步发送；
     * 3. 若未抛异常：将 record 状态置为 SUCCESS(1)、sentAt 置为 LocalDateTime.now()、failReason 置空，更新数据库并返回 true；
     * 4. 若捕获异常（如 Mock 网关返回 HTTP 503、超时或三方业务失败）：将状态置为 FAILED(2)、截断记录 failReason，更新数据库并返回 false。
     *
     * @param record 已落库的 INIT 状态明细记录
     * @return 发送成功返回 true，失败返回 false
     */
    private boolean dispatchSyncV1(SendRecord record) {
        try {
            // 1. 组装统一载荷并经 ChannelSenderFactory 路由到对应渠道（确保切回 V1 时邮件/Webhook 同样正常路由）
            MqMessagePayload payload = MqMessagePayload.builder()
                    .bizMsgId(record.getBizMsgId())
                    .taskId(record.getTaskId())
                    .templateCode(record.getTemplateCode())
                    .channelType(record.getChannelType())
                    .receiver(record.getReceiver())
                    .renderedTitle(record.getRenderedTitle())
                    .renderedContent(record.getRenderedContent())
                    .build();

            // 2. 同步阻塞调用对应渠道发送器
            channelSenderFactory.getSender(record.getChannelType()).send(payload);

            // 3. 发送成功：更新明细为 SUCCESS(1) 并记录发送完成时间
            record.setStatus(RecordStatus.SUCCESS.getCode());
            record.setSentAt(LocalDateTime.now());
            record.setFailReason("");
            sendRecordMapper.updateById(record);
            return true;
        } catch (Exception e) {
            // 4. 下游返回 503、超时或业务错误：更新明细为 FAILED(2) 并截断保存失败原因
            log.warn("同步发送下游失败, bizMsgId={}, channelType={}, receiver={}, err={}",
                    record.getBizMsgId(), record.getChannelType(), record.getReceiver(), e.getMessage());
            record.setStatus(RecordStatus.FAILED.getCode());
            record.setFailReason(truncateReason(e.getMessage()));
            sendRecordMapper.updateById(record);
            return false;
        }
    }

    /**
     * V2 异步削峰受理主路径（单发与批量群发共用）。
     *
     * <p>主要处理流程：
     * 1. 逐条执行前置责任链（参数渲染 -> 黑名单/敏感词 -> Redis ZSet+Lua 频控），划分 BLOCKED 与放行 INIT 列表；
     * 2. 调用 outboxMessageService.saveAndScheduleDispatch 在单事务内落库 send_task、send_record 与 local_message；
     * 3. 事务提交后由 afterCommit 异步投递至 RocketMQ 高优/普通 Topic，主接口直接毫秒级返回受理回执。
     *
     * @param template       消息模板
     * @param receivers      接收人列表
     * @param params         占位符参数
     * @param customBizMsgId 单发时可选自定义幂等 ID（批量时传 null）
     * @param createdBy      调用方标识
     * @return 受理回执（放行记录初始状态为 INIT=0，拦截记录为 BLOCKED=3）
     */
    private MessageSendResp acceptAsyncV2(MsgTemplate template,
                                          List<String> receivers,
                                          Map<String, String> params,
                                          String customBizMsgId,
                                          String createdBy) {
        int totalCount = receivers.size();
        List<SendRecord> allRecords = new ArrayList<>(totalCount);
        List<SendRecord> passedRecords = new ArrayList<>(totalCount);
        List<String[]> acquiredQuotas = new ArrayList<>(totalCount);
        int blockedCount = 0;

        // 1. 逐条过前置责任链安检，按拦截/放行分流组装明细记录（记录已扣减的 Redis 频控 member 以便事务回滚补偿）
        for (int i = 0; i < totalCount; i++) {
            String receiver = normalizeReceiver(receivers.get(i));
            String rateLimitMember = System.currentTimeMillis() + ":" + UUID.randomUUID();
            FilterContext ctx = FilterContext.builder()
                    .template(template)
                    .receiver(receiver)
                    .params(params)
                    .rateLimitMember(rateLimitMember)
                    .build();
            filterChainExecutor.execute(ctx);
            if (ctx.isRateLimitAcquired()) {
                acquiredQuotas.add(new String[]{receiver, rateLimitMember});
            }

            String bizMsgId = (i == 0 && StringUtils.hasText(customBizMsgId))
                    ? customBizMsgId.trim()
                    : "MSG-" + UUID.randomUUID().toString().replace("-", "").substring(0, 16);

            SendRecord record = new SendRecord();
            record.setBizMsgId(bizMsgId);
            record.setTemplateCode(template.getTemplateCode());
            record.setChannelType(template.getChannelType());
            record.setReceiver(receiver);
            record.setRenderedTitle(ctx.getRenderedTitle() != null ? ctx.getRenderedTitle() : "");
            record.setRenderedContent(ctx.getRenderedContent() != null ? ctx.getRenderedContent() : "");
            record.setRetryCount(0);

            if (ctx.isBlocked()) {
                record.setStatus(RecordStatus.BLOCKED.getCode());
                record.setFailReason(truncateReason(ctx.getBlockReason()));
                blockedCount++;
            } else {
                record.setStatus(RecordStatus.INIT.getCode());
                record.setFailReason("");
                passedRecords.add(record);
            }
            allRecords.add(record);
        }

        // 2. 构造主任务（全部被拦截直接置终态 3-部分失败，存在待投递记录则置 1-执行中，等待消费者原子推进终态）
        SendTask task = new SendTask();
        task.setTaskNo("TASK-" + UUID.randomUUID().toString().replace("-", "").substring(0, 16));
        task.setTemplateCode(template.getTemplateCode());
        task.setChannelType(template.getChannelType());
        task.setPriority(template.getPriority());
        task.setTotalCount(totalCount);
        task.setSuccessCount(0);
        task.setFailCount(blockedCount);
        task.setStatus(passedRecords.isEmpty() ? 3 : 1);
        task.setCreatedBy(StringUtils.hasText(createdBy) ? createdBy : "system");

        // 3. 单事务写三张表并在 afterCommit 后异步投递 RocketMQ；若 DB 事务回滚，尽力 ZREM 回补已扣减的 Redis 频控额度
        try {
            outboxMessageService.saveAndScheduleDispatch(task, allRecords, passedRecords);
        } catch (RuntimeException e) {
            rollbackAcquiredQuotas(template.getTemplateCode(), acquiredQuotas);
            throw e;
        }

        // 4. 组装毫秒级受理回执返回调用方
        List<MessageSendResp.RecordResult> results = new ArrayList<>(totalCount);
        for (SendRecord record : allRecords) {
            results.add(MessageSendResp.RecordResult.builder()
                    .bizMsgId(record.getBizMsgId())
                    .receiver(record.getReceiver())
                    .status(record.getStatus())
                    .failReason(record.getFailReason())
                    .build());
        }

        return MessageSendResp.builder()
                .taskNo(task.getTaskNo())
                .taskId(task.getId())
                .totalCount(totalCount)
                .successCount(0)
                .failCount(0)
                .blockedCount(blockedCount)
                .results(results)
                .build();
    }

    /**
     * 当 Outbox 写库事务回滚时，按记录的 (receiver, rateLimitMember) 逐条尽力回补 Redis 用户频控配额。
     *
     * @param templateCode   模板编码
     * @param acquiredQuotas 本次前置责任链已扣减配额的接收人与成员 ID 列表
     */
    private void rollbackAcquiredQuotas(String templateCode, List<String[]> acquiredQuotas) {
        if (acquiredQuotas == null || acquiredQuotas.isEmpty()) {
            return;
        }
        for (String[] pair : acquiredQuotas) {
            redisLuaRateLimiter.releaseUserQuota(templateCode, pair[0], pair[1]);
        }
    }

    private String normalizeReceiver(String receiver) {
        return receiver == null ? "" : receiver.trim();
    }

    private String truncateReason(String reason) {
        if (reason == null) {
            return "";
        }
        return reason.length() <= 500 ? reason : reason.substring(0, 500);
    }
}
