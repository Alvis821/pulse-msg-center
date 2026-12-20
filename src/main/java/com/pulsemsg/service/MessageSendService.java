package com.pulsemsg.service;

import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.pulsemsg.dto.MessageBatchSendReq;
import com.pulsemsg.dto.MessageSendReq;
import com.pulsemsg.dto.MessageSendResp;
import com.pulsemsg.entity.SendRecord;
import com.pulsemsg.entity.SendTask;

/**
 * 消息发送与发送进度查询核心业务接口。
 *
 * <p>支持单条实时发送与批量群发（通过 pulse.send.async-enabled 支持 V2 Outbox + RocketMQ 异步削峰主路径
 * 与 V1 同步直发基线模式平滑切换），并提供批次任务进度与发送明细分页查询。
 */
public interface MessageSendService {

    /**
     * 单条消息发送（POST /api/messages/send）。
     *
     * @param req 单条发送请求
     * @return 发送任务与明细回执
     */
    MessageSendResp sendSingle(MessageSendReq req);

    /**
     * 批量群发消息（POST /api/messages/batch）。
     *
     * @param req 批量群发请求
     * @return 批次任务汇总与逐条发送/拦截明细
     */
    MessageSendResp sendBatch(MessageBatchSendReq req);

    /**
     * 按批次编号查询主任务进度（GET /api/messages/tasks/{taskNo}）。
     *
     * @param taskNo 批次任务唯一编号
     * @return 批次主任务实体
     */
    SendTask getTaskByNo(String taskNo);

    /**
     * 分页条件查询单条发送明细（GET /api/messages/records）。
     *
     * @param taskId       可选，按主任务 ID 过滤
     * @param templateCode 可选，按模板编码过滤（配合 status 命中 idx_tpl_status_created）
     * @param status       可选，按明细状态过滤（0-待发 1-成功 2-失败 3-拦截）
     * @param receiver     可选，按接收人精确过滤
     * @param pageNum      当前页码
     * @param pageSize     每页条数
     * @return 分页发送明细
     */
    Page<SendRecord> pageRecords(Long taskId, String templateCode, Integer status, String receiver, int pageNum, int pageSize);

    default Page<SendRecord> pageRecords(Long taskId, Integer status, String receiver, int pageNum, int pageSize) {
        return pageRecords(taskId, null, status, receiver, pageNum, pageSize);
    }
}
