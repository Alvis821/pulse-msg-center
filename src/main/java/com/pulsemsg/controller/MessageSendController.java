package com.pulsemsg.controller;

import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.pulsemsg.common.Result;
import com.pulsemsg.dto.MessageBatchSendReq;
import com.pulsemsg.dto.MessageSendReq;
import com.pulsemsg.dto.MessageSendResp;
import com.pulsemsg.entity.SendRecord;
import com.pulsemsg.entity.SendTask;
import com.pulsemsg.service.MessageSendService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * 消息发送与发送明细查询接口（/api/messages）。
 *
 * <p>严格保持薄 Controller：触发 @Valid 校验并委托 MessageSendService 执行，异常交由 GlobalExceptionHandler 统一处理。
 */
@RestController
@RequestMapping("/api/messages")
@RequiredArgsConstructor
@Tag(name = "消息发送与查询")
public class MessageSendController {

    private final MessageSendService messageSendService;

    /**
     * 单条消息发送（POST /api/messages/send）。
     *
     * <p>主要处理流程：
     * 1. 通过 @Valid 校验 templateCode 与 receiver 非空；
     * 2. 调用 messageSendService.sendSingle(req) 执行完整发送链路并包装 Result.ok 返回。
     *
     * @param req 单条发送请求体
     * @return 发送任务与明细回执
     */
    @PostMapping("/send")
    @Operation(summary = "单条消息发送")
    public Result<MessageSendResp> sendSingle(@Valid @RequestBody MessageSendReq req) {
        return Result.ok(messageSendService.sendSingle(req));
    }

    /**
     * 批量群发消息（POST /api/messages/batch）。
     *
     * <p>主要处理流程：
     * 1. 通过 @Valid 校验接收人列表非空且不超过 500 人；
     * 2. 调用 messageSendService.sendBatch(req) 执行批量发送并包装 Result.ok 返回。
     *
     * @param req 批量发送请求体
     * @return 批次发送汇总与逐条明细
     */
    @PostMapping("/batch")
    @Operation(summary = "批量群发消息")
    public Result<MessageSendResp> sendBatch(@Valid @RequestBody MessageBatchSendReq req) {
        return Result.ok(messageSendService.sendBatch(req));
    }

    /**
     * 查询批次主任务进度（GET /api/messages/tasks/{taskNo}）。
     *
     * <p>主要处理流程：
     * 1. 调用 messageSendService.getTaskByNo(taskNo) 查询主任务（不存在自动抛 404）；
     * 2. 用 Result.ok(...) 包装返回。
     *
     * @param taskNo 批次任务唯一编号
     * @return 批次主任务实体
     */
    @GetMapping("/tasks/{taskNo}")
    @Operation(summary = "查询批次任务进度")
    public Result<SendTask> getTaskByNo(@PathVariable String taskNo) {
        SendTask task = messageSendService.getTaskByNo(taskNo);
        return Result.ok(task);
    }

    /**
     * 分页条件查询单条发送明细（GET /api/messages/records）。
     *
     * <p>主要处理流程：
     * 1. 接收可选筛选条件 taskId、templateCode、status、receiver 与分页参数 pageNum、pageSize；
     * 2. 调用 messageSendService.pageRecords(...) 并用 Result.ok(...) 返回。
     *
     * @param taskId       主任务 ID（可选）
     * @param templateCode 模板编码（可选）
     * @param status       记录状态（可选）
     * @param receiver     接收人（可选）
     * @param pageNum      当前页码，默认 1
     * @param pageSize     每页条数，默认 20
     * @return 分页明细记录
     */
    @GetMapping("/records")
    @Operation(summary = "分页查询发送明细")
    public Result<Page<SendRecord>> pageRecords(
            @RequestParam(required = false) Long taskId,
            @RequestParam(required = false) String templateCode,
            @RequestParam(required = false) Integer status,
            @RequestParam(required = false) String receiver,
            @RequestParam(defaultValue = "1") int pageNum,
            @RequestParam(defaultValue = "20") int pageSize) {
        Page<SendRecord> sendRecordPage = messageSendService.pageRecords(
                taskId, templateCode, status, receiver, pageNum, pageSize);
        return Result.ok(sendRecordPage);
    }
}
