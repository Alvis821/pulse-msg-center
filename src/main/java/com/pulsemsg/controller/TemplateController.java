package com.pulsemsg.controller;

import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.pulsemsg.cache.TemplateCacheService;
import com.pulsemsg.common.Result;
import com.pulsemsg.dto.TemplateCreateReq;
import com.pulsemsg.dto.TemplateUpdateReq;
import com.pulsemsg.entity.MsgTemplate;
import com.pulsemsg.service.TemplateService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/**
 * 消息模板管理接口（/api/templates）。
 *
 * <p>仅负责参数接收、触发 @Valid 校验、委托 TemplateService 执行并包装 Result 返回。
 * 业务异常与唯一键冲突由 GlobalExceptionHandler 统一拦截处理。
 */
@RestController
@RequestMapping("/api/templates")
@RequiredArgsConstructor
@Tag(name = "模板管理")
public class TemplateController {

    private final TemplateService templateService;
    private final TemplateCacheService templateCacheService;

    /**
     * 创建消息模板（POST /api/templates）。
     *
     * <p>主要处理流程：
     * 1. 通过 @Valid 校验请求体必填项、格式及枚举范围；
     * 2. 调用 templateService.create(req) 完成校验与落库；
     * 3. 用 Result.ok(...) 包装返回新创建的模板实体。
     *
     * <p>若 templateCode 重复，底层唯一索引冲突交由全局异常处理器返回 409。
     *
     * @param req 创建模板请求体
     * @return 创建后的完整模板实体
     */
    @PostMapping
    @Operation(summary = "创建消息模板")
    public Result<MsgTemplate> create(@Valid @RequestBody TemplateCreateReq req) {
        return Result.ok(templateService.create(req));
    }

    /**
     * 按模板编码查询单条模板（GET /api/templates/{code}）。
     *
     * <p>主要处理流程：
     * 1. 从路径参数获取唯一编码 code；
     * 2. 调用 templateService.getByCode(code) 查询模板（不存在由 Service 抛 404）；
     * 3. 用 Result.ok(...) 包装返回。
     *
     * @param code 业务唯一模板编码
     * @return 匹配的消息模板实体
     */
    @GetMapping("/{code}")
    @Operation(summary = "按编码查询模板")
    public Result<MsgTemplate> getByCode(@PathVariable String code) {
        return Result.ok(templateService.getByCode(code));
    }

    /**
     * 分页条件查询消息模板列表（GET /api/templates）。
     *
     * <p>主要处理流程：
     * 1. 接收分页参数（默认第 1 页、每页 10 条）及可选筛选条件 channelType、status；
     * 2. 调用 templateService.pageList(...) 执行分页查询；
     * 3. 用 Result.ok(...) 包装返回分页结果。
     *
     * @param pageNum     当前页码，默认 1
     * @param pageSize    每页条数，默认 10
     * @param channelType 渠道类型（可选）
     * @param status      模板状态（可选）
     * @return 分页模板数据
     */
    @GetMapping
    @Operation(summary = "分页查询模板列表")
    public Result<Page<MsgTemplate>> pageList(
            @RequestParam(defaultValue = "1") int pageNum,
            @RequestParam(defaultValue = "10") int pageSize,
            @RequestParam(required = false) Integer channelType,
            @RequestParam(required = false) Integer status) {
        return Result.ok(templateService.pageList(pageNum, pageSize, channelType, status));
    }

    /**
     * 根据模板编码局部更新模板（PUT /api/templates/{code}）。
     *
     * <p>主要处理流程：
     * 1. 通过 @Valid 校验请求体中传入的非空字段；
     * 2. 调用 templateService.updateByCode(code, req) 执行局部更新与乐观锁校验；
     * 3. 用 Result.ok(...) 返回更新后的最新模板实体。
     *
     * <p>模板不存在返回 404，乐观锁并发冲突返回 409。
     *
     * @param code 待更新模板的唯一编码
     * @param req  局部更新请求体
     * @return 更新后的消息模板实体
     */
    @PutMapping("/{code}")
    @Operation(summary = "局部更新消息模板")
    public Result<MsgTemplate> updateByCode(@PathVariable String code,
                                            @Valid @RequestBody TemplateUpdateReq req) {
        return Result.ok(templateService.updateByCode(code, req));
    }

    /**
     * 根据模板编码删除模板（DELETE /api/templates/{code}）。
     *
     * <p>主要处理流程：
     * 1. 调用 templateService.deleteByCode(code) 执行删除（不存在由 Service 抛 404）；
     * 2. 返回无数据体的 Result.ok()。
     *
     * @param code 待删除模板的唯一编码
     * @return 空成功响应
     */
    @DeleteMapping("/{code}")
    @Operation(summary = "删除消息模板")
    public Result<Void> deleteByCode(@PathVariable String code) {
        templateService.deleteByCode(code);
        return Result.ok();
    }

    /**
     * 查询模板本地 L1（Caffeine）缓存命中统计（GET /api/templates/cache/stats）。
     *
     * <p>主要处理流程：
     * 1. 调用 templateCacheService.getLocalCacheStats() 获取命中次数、未命中次数、命中率与条目数；
     * 2. 用 Result.ok(...) 包装返回。
     *
     * @return Caffeine 本地缓存运行指标
     */
    @GetMapping("/cache/stats")
    @Operation(summary = "查询本地缓存命中统计")
    public Result<Map<String, Object>> cacheStats() {
        return Result.ok(templateCacheService.getLocalCacheStats());
    }
}
