package com.pulsemsg.controller;

import com.pulsemsg.common.Result;
import com.pulsemsg.dto.MockSmsConfigReq;
import com.pulsemsg.dto.MockSmsSendReq;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.LongAdder;

/**
 * 本地 Mock 短信压测网关（/mock/sms）。
 *
 * <p>用于模拟第三方短信通道的网络延迟与随机故障，支撑 JMeter 压测对比及重试/死信演练。
 * 配置项使用 volatile 保证动态修改的可见性，计数指标使用 LongAdder 降低高并发写竞争。
 */
@Slf4j
@RestController
@RequestMapping("/mock/sms")
@Tag(name = "Mock 短信压测网关")
public class MockSmsController {

    /** 模拟网络耗时（毫秒），默认 50ms */
    private volatile long delayMs = 50L;

    /** 随机失败率（0.0 ~ 1.0），默认 0.0 */
    private volatile double failRate = 0.0;

    /** 累计请求总数 */
    private final LongAdder totalCount = new LongAdder();

    /** 累计发送成功数 */
    private final LongAdder successCount = new LongAdder();

    /** 累计发送失败数 */
    private final LongAdder failCount = new LongAdder();

    /**
     * 模拟发送短信（POST /mock/sms/send）。
     *
     * <p>主要处理流程：
     * 1. totalCount 自增，并将 delayMs、failRate 读取到方法局部变量作为本次请求的快照；
     * 2. 若延迟大于 0 则 Thread.sleep 模拟耗时，捕获 InterruptedException 时需恢复线程中断标志并按失败返回 503；
     * 3. 使用 ThreadLocalRandom.current().nextDouble() 与 failRate 比较，命中失败则 failCount 自增并返回 HTTP 503；
     * 4. 未命中失败则 successCount 自增，组装回执 Map（bizMsgId、phone、delayMs、providerMsgId）并返回 HTTP 200。
     *
     * <p>返回类型用 ResponseEntity 是为了在故障时让真实 HTTP 状态码也为 503（便于 JMeter 和下游客户端直接识别 5xx）。
     *
     * @param req Mock 短信发送请求
     * @return 成功返回 HTTP 200 + Result.ok(回执)，故障返回 HTTP 503 + Result.fail(503, ...)
     */
    @PostMapping("/send")
    @Operation(summary = "模拟发送短信")
    public ResponseEntity<Result<Map<String, Object>>> send(@Valid @RequestBody MockSmsSendReq req) {

        // 1. 总请求数 +1，并读取 volatile 配置快照，避免方法执行期间配置变更导致前后不一致
        totalCount.increment();
        long currentDelay = this.delayMs;
        double currentFailRate = this.failRate;

        // 2. 模拟下游短信网关网络 RT
        if (currentDelay > 0) {
            try {
                Thread.sleep(currentDelay);
            } catch (InterruptedException e) {
                // 捕获中断异常后必须恢复线程中断状态，否则上层（如容器优雅停机）感知不到中断信号
                Thread.currentThread().interrupt();
                failCount.increment();
                return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                        .body(Result.fail(503, "Mock 短信网关请求被中断"));
            }
        }

        // 3. 模拟随机故障（ThreadLocalRandom 避免共享 Random 的 CAS 竞争）
        if (currentFailRate > 0 && ThreadLocalRandom.current().nextDouble() < currentFailRate) {
            failCount.increment();
            log.warn("Mock SMS failed: bizMsgId={}, phone={}, failRate={}",
                    req.getBizMsgId(), req.getPhone(), currentFailRate);
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(Result.fail(503, "Mock 短信网关模拟故障"));
        }

        // 4. 模拟发送成功（高并发压测下成功日志用 debug，避免同步打 info 日志把吞吐拖垮）
        successCount.increment();
        String providerMsgId = "MOCK-" + UUID.randomUUID().toString().substring(0, 8);
        log.debug("Mock SMS sent: bizMsgId={}, phone={}, providerMsgId={}",
                req.getBizMsgId(), req.getPhone(), providerMsgId);

        Map<String, Object> data = new LinkedHashMap<>();
        data.put("bizMsgId", req.getBizMsgId());
        data.put("phone", req.getPhone());
        data.put("delayMs", currentDelay);
        data.put("providerMsgId", providerMsgId);
        return ResponseEntity.ok(Result.ok(data));
    }

    /**
     * 动态修改模拟延迟与随机失败率（POST /mock/sms/config）。
     *
     * <p>主要处理流程：
     * 1. 局部更新：req.getDelayMs() 不为 null 时更新 delayMs；
     * 2. req.getFailRate() 不为 null 时更新 failRate；
     * 3. 记录一条 info 日志，并用 LinkedHashMap 返回当前生效的 delayMs 和 failRate。
     *
     * @param req 故障与延迟注入配置（delayMs 与 failRate 均可选）
     * @return 更新后当前生效的配置快照
     */
    @PostMapping("/config")
    @Operation(summary = "动态修改延迟与故障率")
    public Result<Map<String, Object>> updateConfig(@Valid @RequestBody MockSmsConfigReq req) {
        // 1. 局部更新：只覆盖非 null 字段（范围校验已由 @Valid 完成）
        if (req.getDelayMs() != null) this.delayMs = req.getDelayMs();
        if (req.getFailRate() != null) this.failRate = req.getFailRate();

        // 2. 记录配置变更日志，方便压测复盘时间点
        log.info("Mock SMS config updated: delayMs={}ms, failRate={}", this.delayMs, this.failRate);

        // 3. 返回当前生效配置（用 LinkedHashMap 保证返回 JSON 字段顺序固定）
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("delayMs", this.delayMs);
        data.put("failRate", this.failRate);
        return Result.ok(data);
    }

    /**
     * 查询当前配置与收发统计（GET /mock/sms/stats）。
     *
     * <p>主要处理流程：
     * 1. 创建 LinkedHashMap 放入当前生效的 delayMs、failRate；
     * 2. 调用 LongAdder.sum() 读取并放入 totalCount、successCount、failCount；
     * 3. 可选计算 actualFailRate（total > 0 ? (double) fail / total : 0.0）一并返回。
     *
     * @return 当前配置及累计收发统计数据
     */
    @GetMapping("/stats")
    @Operation(summary = "查询配置与收发统计")
    public Result<Map<String, Object>> stats() {
        // 1. 先把 LongAdder 汇总值读到局部变量，避免下面既 put 又计算时重复遍历 Cell[] 数组
        long total = totalCount.sum();
        long success = successCount.sum();
        long fail = failCount.sum();
        double actualFailRate = total > 0 ? (double) fail / total : 0.0;

        // 2. 组装配置与实时统计指标返回
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("delayMs", this.delayMs);
        data.put("failRate", this.failRate);
        data.put("totalCount", total);
        data.put("successCount", success);
        data.put("failCount", fail);
        data.put("actualFailRate", actualFailRate);
        return Result.ok(data);
    }
}
