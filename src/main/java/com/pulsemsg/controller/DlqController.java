package com.pulsemsg.controller;

import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.pulsemsg.common.Result;
import com.pulsemsg.entity.DlqAlertLog;
import com.pulsemsg.mq.DlqAlertService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * 死信队列异常告警查询与人工一键重放接口（/api/dlq）。
 */
@RestController
@RequestMapping("/api/dlq")
@RequiredArgsConstructor
@Tag(name = "死信告警与人工重放")
public class DlqController {

    private final DlqAlertService dlqAlertService;

    /**
     * 分页查询死信异常告警列表（GET /api/dlq/alerts）。
     *
     * @param pageNum      当前页码，默认 1
     * @param pageSize     每页条数，默认 10
     * @param handleStatus 处理状态筛选（可选：0-待处理 1-已重放 2-已忽略）
     * @return 死信告警分页数据
     */
    @GetMapping("/alerts")
    @Operation(summary = "分页查询死信异常告警")
    public Result<Page<DlqAlertLog>> listAlerts(
            @RequestParam(defaultValue = "1") int pageNum,
            @RequestParam(defaultValue = "10") int pageSize,
            @RequestParam(required = false) Integer handleStatus) {
        return Result.ok(dlqAlertService.pageAlerts(handleStatus, pageNum, pageSize));
    }

    /**
     * 人工一键重放单条死信消息（POST /api/dlq/alerts/{id}/replay）。
     *
     * @param id 死信告警记录主键 ID
     * @return 重放后的告警记录
     */
    @PostMapping("/alerts/{id}/replay")
    @Operation(summary = "一键重放单条死信消息")
    public Result<DlqAlertLog> replay(@PathVariable Long id) {
        return Result.ok(dlqAlertService.replay(id));
    }

    /**
     * 将待处理的死信告警标记为已忽略（POST /api/dlq/alerts/{id}/ignore）。
     *
     * @param id 死信告警记录主键 ID
     * @return 更新后的告警记录
     */
    @PostMapping("/alerts/{id}/ignore")
    @Operation(summary = "忽略单条死信告警")
    public Result<DlqAlertLog> ignore(@PathVariable Long id) {
        return Result.ok(dlqAlertService.ignore(id));
    }
}
