package com.pulsemsg.controller;

import com.pulsemsg.common.Result;
import com.pulsemsg.dto.PoolConfigUpdateReq;
import com.pulsemsg.dto.PoolMetricsSnapshot;
import com.pulsemsg.executor.ChannelThreadPoolManager;
import com.pulsemsg.outbox.OutboxMessageService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/**
 * 线程池监控与运行期动态调参接口（/api/monitor）。
 */
@RestController
@RequestMapping("/api/monitor")
@RequiredArgsConstructor
@Tag(name = "线程池监控与动态调参")
public class MonitorController {

    private final ChannelThreadPoolManager threadPoolManager;
    private final OutboxMessageService outboxMessageService;

    /**
     * 查询所有隔离线程池实时状态与累计指标（GET /api/monitor/pools）。
     *
     * @return 全部线程池监控快照列表
     */
    @GetMapping("/pools")
    @Operation(summary = "查询所有隔离线程池监控指标")
    public Result<List<PoolMetricsSnapshot>> listPools() {
        return Result.ok(threadPoolManager.getAllPoolMetrics());
    }

    /**
     * 查询单个隔离线程池实时状态（GET /api/monitor/pools/{poolName}）。
     *
     * @param poolName 线程池名称（high / normal）
     * @return 指定线程池监控快照
     */
    @GetMapping("/pools/{poolName}")
    @Operation(summary = "查询单个隔离线程池监控指标")
    public Result<PoolMetricsSnapshot> getPool(@PathVariable String poolName) {
        return Result.ok(threadPoolManager.getPoolMetrics(poolName));
    }

    /**
     * 运行期热修改指定隔离线程池核心/最大线程数与空闲存活时间（PUT /api/monitor/pools/{poolName}）。
     *
     * @param poolName 线程池名称（high / normal）
     * @param req      动态调参请求体
     * @return 修改生效后的线程池快照
     */
    @PutMapping("/pools/{poolName}")
    @Operation(summary = "动态调整隔离线程池参数")
    public Result<PoolMetricsSnapshot> updatePool(@PathVariable String poolName,
                                                  @Valid @RequestBody PoolConfigUpdateReq req) {
        return Result.ok(threadPoolManager.updatePoolConfig(poolName, req));
    }

    /**
     * 查询 Outbox afterCommit 异步投递线程池状态与队列满降级计数（GET /api/monitor/outbox）。
     *
     * @return Outbox 异步投递线程池运行指标
     */
    @GetMapping("/outbox")
    @Operation(summary = "查询 Outbox 异步投递监控指标")
    public Result<Map<String, Object>> getOutboxMetrics() {
        return Result.ok(outboxMessageService.getAfterCommitPoolMetrics());
    }
}
