package com.pulsemsg.executor;

import com.pulsemsg.common.BizException;
import com.pulsemsg.dto.PoolConfigUpdateReq;
import com.pulsemsg.dto.PoolMetricsSnapshot;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 消费端 JUC 双隔离线程池管理器（高优实时池 vs 普通批量池）。
 *
 * <p>为高优通道与普通批量通道分配完全独立的 ThreadPoolExecutor 与有界队列：
 * 高优池采用自定义 CallerRunsPolicy 实现平滑反压、尽量避免验证码进 10s MQ 延迟重试；
 * 普通批量池采用自定义 AbortPolicy 抛 RejectedExecutionException，将洪峰压力顶回 RocketMQ %RETRY% 阶梯退避。
 * 同时支持运行期安全动态调参、LongAdder 指标监控与 @PreDestroy 优雅停机排空。
 */
@Slf4j
@Component
public class ChannelThreadPoolManager {

    /** 高优实时通道线程池名称 */
    public static final String POOL_HIGH = "high";

    /** 普通批量通道线程池名称 */
    public static final String POOL_NORMAL = "normal";

    private final ThreadPoolProperties properties;
    private final PoolMetricsCollector metricsCollector;
    private final Map<String, ThreadPoolExecutor> pools = new LinkedHashMap<>();
    private final Map<String, String> policyNames = new LinkedHashMap<>();

    public ChannelThreadPoolManager(ThreadPoolProperties properties, PoolMetricsCollector metricsCollector) {
        this.properties = properties;
        this.metricsCollector = metricsCollector;
        initPools();
    }

    /**
     * 初始化高优池与普通批量池，并注册到内部池映射表。
     *
     * <p>主要处理流程：
     * 1. 调用 buildExecutor(POOL_HIGH, properties.getHigh(), buildRejectionHandler(POOL_HIGH)) 创建高优池并放入 pools；
     * 2. 调用 buildExecutor(POOL_NORMAL, properties.getNormal(), buildRejectionHandler(POOL_NORMAL)) 创建普通池并放入 pools；
     * 3. 在 policyNames 中分别记录 POOL_HIGH -> "CallerRunsPolicy" 与 POOL_NORMAL -> "AbortPolicy"；
     * 4. 打印一条 info 日志输出双池初始化参数（core / max / queueCapacity / keepAliveSeconds）。
     */
    private void initPools() {
        ThreadPoolProperties.PoolSpec highSpec = properties.getHigh();
        ThreadPoolProperties.PoolSpec normalSpec = properties.getNormal();

        pools.put(POOL_HIGH, buildExecutor(POOL_HIGH, highSpec, buildRejectionHandler(POOL_HIGH)));
        pools.put(POOL_NORMAL, buildExecutor(POOL_NORMAL, normalSpec, buildRejectionHandler(POOL_NORMAL)));

        policyNames.put(POOL_HIGH, "CallerRunsPolicy");
        policyNames.put(POOL_NORMAL, "AbortPolicy");

        log.info("初始化隔离线程池完成: high(core={}, max={}, queue={}, keepAlive={}s), normal(core={}, max={}, queue={}, keepAlive={}s)",
                highSpec.getCorePoolSize(), highSpec.getMaxPoolSize(), highSpec.getQueueCapacity(), highSpec.getKeepAliveSeconds(),
                normalSpec.getCorePoolSize(), normalSpec.getMaxPoolSize(), normalSpec.getQueueCapacity(), normalSpec.getKeepAliveSeconds());
    }

    /**
     * 构造单个隔离线程池（显式 7 参数 + 自定义命名 ThreadFactory + 有界 ArrayBlockingQueue）。
     *
     * <p>主要处理流程：
     * 1. 创建局部 AtomicInteger(1) 与自定义 ThreadFactory，命名格式为 "pulse-" + poolName + "-worker-" + seq.getAndIncrement()，
     *    并将线程设为非守护线程（setDaemon(false)），确保停机时可配合 awaitTermination 排空存量任务；
     * 2. 使用 new ArrayBlockingQueue<>(spec.getQueueCapacity()) 作为有界工作队列（禁用无界队列防 OOM）；
     * 3. 显式调用 7 参数构造器创建并返回 ThreadPoolExecutor。
     *
     * @param poolName        线程池标识（high / normal）
     * @param spec            线程池规格参数
     * @param rejectedHandler 差异化拒绝策略处理器
     * @return 构建好的 ThreadPoolExecutor 实例
     */
    private ThreadPoolExecutor buildExecutor(String poolName,
                                             ThreadPoolProperties.PoolSpec spec,
                                             RejectedExecutionHandler rejectedHandler) {
        AtomicInteger seq = new AtomicInteger(1);
        ThreadFactory threadFactory = runnable -> {
            Thread thread = new Thread(
                    runnable,
                    "pulse-" + poolName + "-worker-" + seq.getAndIncrement()
            );
            thread.setDaemon(false);
            return thread;
        };
        BlockingQueue<Runnable> workQueue = new ArrayBlockingQueue<>(spec.getQueueCapacity());
        return new ThreadPoolExecutor(
                spec.getCorePoolSize(),
                spec.getMaxPoolSize(),
                spec.getKeepAliveSeconds(),
                TimeUnit.SECONDS,
                workQueue,
                threadFactory,
                rejectedHandler
        );
    }

    /**
     * 按通道类型构造差异化拒绝策略处理器（统一记录拒绝指标与 warn 日志）。
     *
     * <p>主要处理流程：
     * 1. 若 poolName 等于 POOL_HIGH（自定义 CallerRunsPolicy）：
     *    a. 调用 metricsCollector.recordRejected(poolName) 并打印 warn 日志（含 poolName、activeCount、queueSize）；
     *    b. 若 executor.isShutdown() 为 true，必须抛出 RejectedExecutionException（否则上层 Future.get 会无限死等）；
     *    c. 否则在调用线程直接执行 r.run() 实现平滑反压；
     * 2. 否则（POOL_NORMAL 自定义 AbortPolicy）：
     *    a. 调用 metricsCollector.recordRejected(poolName) 并打印 warn 日志；
     *    b. 抛出 RejectedExecutionException，触发 RocketMQ 消费端返回 RECONSUME_LATER 将洪峰压力顶回 Broker %RETRY%。
     *
     * @param poolName 线程池标识
     * @return 自定义拒绝策略处理器
     */
    private RejectedExecutionHandler buildRejectionHandler(String poolName) {
        if (POOL_HIGH.equals(poolName)) {
            // 高优池：自定义 CallerRunsPolicy（埋点 + 告警 + 回退调用线程同步执行，避免进 10s MQ 延迟重试）
            return (r, executor) -> {
                metricsCollector.recordRejected(poolName);
                log.warn("高优线程池触发回压(CallerRunsPolicy): pool={}, active={}, queueSize={}",
                        poolName, executor.getActiveCount(), executor.getQueue().size());
                if (executor.isShutdown()) {
                    throw new RejectedExecutionException("高优线程池已关闭，拒绝执行任务: " + poolName);
                }
                r.run();
            };
        }

        // 普通批量池：自定义 AbortPolicy（埋点 + 告警 + 抛异常触发 RocketMQ 返回 RECONSUME_LATER 进 %RETRY%）
        return (r, executor) -> {
            metricsCollector.recordRejected(poolName);
            log.warn("普通批量线程池已满触发拒绝(AbortPolicy): pool={}, active={}, queueSize={}",
                    poolName, executor.getActiveCount(), executor.getQueue().size());
            throw new RejectedExecutionException("普通批量线程池已满，拒绝执行任务: " + poolName);
        };
    }

    /**
     * 提交高优通道消费任务到高优隔离池，并等待执行结果以防止 MQ 假签收丢消息。
     *
     * @param task 消费执行任务
     */
    public void executeHigh(Runnable task) {
        executeAndWait(POOL_HIGH, task);
    }

    /**
     * 提交普通批量消费任务到普通隔离池，并等待执行结果以防止 MQ 假签收丢消息。
     *
     * @param task 消费执行任务
     */
    public void executeNormal(Runnable task) {
        executeAndWait(POOL_NORMAL, task);
    }

    /**
     * 将任务提交到指定隔离线程池并同步等待其完成（防止“内存队列假签收”导致宕机丢消息或吞掉 503 重试异常）。
     *
     * <p>主要处理流程：
     * 1. 校验 task 非 null 并通过 requirePool(poolName) 获取目标线程池，调用 metricsCollector.recordSubmitted(normalizedName)；
     * 2. 用 executor.submit(...) 包装执行 task：正常结束调用 recordSucceeded，抛出 Throwable 时调用 recordFailed 并继续重抛；
     * 3. 若 submit 直接触发 RejectedExecutionException（如普通池打满走 AbortPolicy），直接向上抛出让 MQ 触发 %RETRY%；
     * 4. 调用 future.get(properties.getTaskTimeoutSeconds(), TimeUnit.SECONDS) 等待结果：
     *    a. 捕获 ExecutionException：取出 getCause()，若是 RuntimeException 直接重抛，否则包装为 RuntimeException 抛出；
     *    b. 捕获 TimeoutException：调用 future.cancel(true)、recordFailed，并抛 RuntimeException 触发 MQ 重试；
     *    c. 捕获 InterruptedException：恢复中断标志 Thread.currentThread().interrupt()、cancel 任务、recordFailed 并抛 RuntimeException。
     *
     * <p>JDK 底层边界注意：当 high 池队列满触发自定义 CallerRunsPolicy 时，ThreadPoolExecutor.submit() 会在返回 Future 之前
     * 直接在调用线程同步跑完 task.run()，因此该路径下外层 future.get(10s) 无法中断正在同步执行的任务；
     * 防止下游假死的超时兜底依赖 HttpClientConfig 的底层连接超时（2s）与读超时（3s）。
     *
     * @param poolName 线程池名称（high / normal）
     * @param task     待执行的业务消费任务
     */
    public void executeAndWait(String poolName, Runnable task) {
        if (task == null) throw new IllegalArgumentException("task 不能为空");
        ThreadPoolExecutor executor = requirePool(poolName);
        String normalizedName = normalizePoolName(poolName);
        metricsCollector.recordSubmitted(normalizedName);

        // 用 CAS 保证单条任务的成败结果只记账一次（防超时 cancel 后主线程与工作线程重复加 failed）
        AtomicBoolean outcomeRecorded = new AtomicBoolean(false);
        Future<?> future = executor.submit(() -> {
            try {
                task.run();
                if (outcomeRecorded.compareAndSet(false, true)) {
                    metricsCollector.recordSucceeded(normalizedName);
                }
            } catch (Throwable t) {
                if (outcomeRecorded.compareAndSet(false, true)) {
                    metricsCollector.recordFailed(normalizedName);
                }
                throw t;
            }
        });

        try {
            future.get(properties.getTaskTimeoutSeconds(), TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException re) {
                throw re;
            }
            if (cause instanceof Error err) {
                throw err;
            }
            throw new RuntimeException("隔离线程池任务执行失败: pool=" + normalizedName, cause);
        } catch (TimeoutException e) {
            future.cancel(true);
            if (outcomeRecorded.compareAndSet(false, true)) {
                metricsCollector.recordFailed(normalizedName);
            }
            throw new RuntimeException("隔离线程池任务执行超时: pool=" + normalizedName, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            future.cancel(true);
            if (outcomeRecorded.compareAndSet(false, true)) {
                metricsCollector.recordFailed(normalizedName);
            }
            throw new RuntimeException("隔离线程池等待任务被中断: pool=" + normalizedName, e);
        }
    }

    /**
     * 运行期动态调整指定线程池的核心线程数、最大线程数与空闲存活时间（支持局部更新）。
     *
     * <p>主要处理流程：
     * 1. 通过 requirePool(poolName) 获取目标线程池（不存在抛 BizException 404）；
     * 2. 读取旧参数，将 req 中非 null 的字段合并为目标值 newCore、newMax、newKeepAlive；
     * 3. 校验 newCore <= newMax，否则抛 BizException(400, "corePoolSize 不能大于 maxPoolSize")；
     * 4. 按安全顺序更新避免触发 JDK IllegalArgumentException：
     *    a. 若 newCore > executor.getMaximumPoolSize()（扩容跨过旧上限），先 setMaximumPoolSize(newMax) 再 setCorePoolSize(newCore)；
     *    b. 否则（缩容或未跨旧上限），先 setCorePoolSize(newCore) 再 setMaximumPoolSize(newMax)；
     * 5. 若 req.getKeepAliveSeconds() 不为 null，调用 executor.setKeepAliveTime(newKeepAlive, TimeUnit.SECONDS)；
     * 6. 打印 info 日志记录调参前后变化，返回 getPoolMetrics(poolName) 最新快照。
     *
     * @param poolName 线程池名称（high / normal）
     * @param req      动态调参请求
     * @return 生效后的线程池最新快照
     */
    public synchronized PoolMetricsSnapshot updatePoolConfig(String poolName, PoolConfigUpdateReq req) {
        ThreadPoolExecutor executor = requirePool(poolName);
        String normalized = normalizePoolName(poolName);
        if (req == null) return getPoolMetrics(normalized);

        int oldCore = executor.getCorePoolSize();
        int oldMax = executor.getMaximumPoolSize();
        long oldKeepAlive = executor.getKeepAliveTime(TimeUnit.SECONDS);

        int newCore = req.getCorePoolSize() != null ? req.getCorePoolSize() : oldCore;
        int newMax = req.getMaxPoolSize() != null ? req.getMaxPoolSize() : oldMax;
        long newKeepAlive = req.getKeepAliveSeconds() != null ? req.getKeepAliveSeconds() : oldKeepAlive;

        if (newCore <= 0) throw new BizException(400, "corePoolSize 必须大于 0");
        if (newMax <= 0) throw new BizException(400, "maxPoolSize 必须大于 0");
        if (newCore > newMax) throw new BizException(400, "corePoolSize 不能大于 maxPoolSize");
        if (newKeepAlive < 0) throw new BizException(400, "keepAliveSeconds 不能小于 0");

        try {
            // 防坑顺序：跨过旧 max 时先扩容 max；否则先 setCore 再 setMax
            if (newCore > executor.getMaximumPoolSize()) {
                executor.setMaximumPoolSize(newMax);
                executor.setCorePoolSize(newCore);
            } else {
                executor.setCorePoolSize(newCore);
                executor.setMaximumPoolSize(newMax);
            }
            if (req.getKeepAliveSeconds() != null) {
                executor.setKeepAliveTime(newKeepAlive, TimeUnit.SECONDS);
            }
        } catch (IllegalArgumentException e) {
            throw new BizException(400, "线程池参数不合法: " + e.getMessage());
        }

        log.info("动态调整线程池: pool={}, core {}->{}, max {}->{}, keepAlive {}s->{}s",
                normalized, oldCore, newCore, oldMax, newMax, oldKeepAlive, newKeepAlive);

        return getPoolMetrics(normalized);
    }

    /**
     * 查询全部隔离线程池的实时状态与累计统计快照。
     *
     * <p>主要处理流程：
     * 1. 遍历 pools 的全部 key，依次调用 getPoolMetrics(name) 收集为列表返回。
     *
     * @return 所有隔离线程池的实时快照列表
     */
    public List<PoolMetricsSnapshot> getAllPoolMetrics() {
        List<PoolMetricsSnapshot> result = new java.util.ArrayList<>(pools.size());
        for (String name : pools.keySet()) result.add(getPoolMetrics(name));
        return result;
    }

    /**
     * 查询单个隔离线程池的实时状态与累计统计快照。
     *
     * <p>主要处理流程：
     * 1. 通过 requirePool(poolName) 获取目标线程池与规范化名称；
     * 2. 结合 ThreadPoolExecutor 实时状态方法（getActiveCount、getPoolSize、getLargestPoolSize、
     *    getQueue().size()、getQueue().remainingCapacity()、getCompletedTaskCount 等）与 PoolMetricsCollector
     *    累计指标，构建并返回 PoolMetricsSnapshot。
     *
     * @param poolName 线程池名称（high / normal）
     * @return 指定线程池的实时快照
     */
    public PoolMetricsSnapshot getPoolMetrics(String poolName) {
        ThreadPoolExecutor executor = requirePool(poolName);
        String normalized = normalizePoolName(poolName);

        return PoolMetricsSnapshot.builder()
                .poolName(normalized)
                .rejectionPolicy(policyNames.get(normalized))
                // 实时状态
                .corePoolSize(executor.getCorePoolSize())
                .maxPoolSize(executor.getMaximumPoolSize())
                .keepAliveSeconds(executor.getKeepAliveTime(TimeUnit.SECONDS))
                .activeCount(executor.getActiveCount())
                .poolSize(executor.getPoolSize())
                .largestPoolSize(executor.getLargestPoolSize())
                .queueSize(executor.getQueue().size())
                .queueRemainingCapacity(executor.getQueue().remainingCapacity())
                .completedTaskCount(executor.getCompletedTaskCount())
                .shutdown(executor.isShutdown())
                // 累计指标
                .submittedCount(metricsCollector.getSubmitted(normalized))
                .succeededCount(metricsCollector.getSucceeded(normalized))
                .failedCount(metricsCollector.getFailed(normalized))
                .rejectedCount(metricsCollector.getRejected(normalized))
                .build();
    }

    /**
     * 容器关闭前优雅停机：停止接收新任务，限期排空存量任务，超时再强制中断。
     *
     * <p>主要处理流程：
     * 1. 遍历 pools 全部线程池，先统一调用 executor.shutdown() 拒绝新任务、继续处理队列存量任务；
     * 2. 再次遍历每个线程池，调用 executor.awaitTermination(properties.getShutdownAwaitSeconds(), TimeUnit.SECONDS) 等待排空；
     * 3. 若返回 false（超时未排空），打印 warn 日志记录剩余队列数并调用 executor.shutdownNow() 强制中断；
     * 4. 若捕获 InterruptedException，调用 executor.shutdownNow() 并执行 Thread.currentThread().interrupt() 恢复中断标志。
     */
    @PreDestroy
    public void shutdownGracefully() {
       if(pools.isEmpty()) return;
       for (Map.Entry<String, ThreadPoolExecutor> entry : pools.entrySet()) {
            try {
                entry.getValue().shutdown();
                log.info("线程池已 shutdown: pool={}", entry.getKey());
            } catch (Exception e) {
                log.warn("线程池 shutdown 异常: pool={}", entry.getKey(), e);
            }
        }
        for (Map.Entry<String, ThreadPoolExecutor> entry : pools.entrySet()) {
            String name = entry.getKey();
            ThreadPoolExecutor executor = entry.getValue();
            try {
                boolean terminated = executor.awaitTermination(
                        properties.getShutdownAwaitSeconds(), TimeUnit.SECONDS);
                if (!terminated) {
                    int remaining = executor.getQueue().size();
                    log.warn("线程池超时未排空，强制 shutdownNow: pool={}, 剩余队列={}", name, remaining);
                    executor.shutdownNow();
                } else {
                    log.info("线程池已排空并终止: pool={}", name);
                }
            } catch (InterruptedException e) {
                executor.shutdownNow();
                Thread.currentThread().interrupt();
                log.warn("等待线程池排空被中断，已强制 shutdownNow: pool={}", name);
            }
        }

        log.info("优雅停机完成");
    }

    /**
     * 校验并返回规范化的线程池名称与对应 ThreadPoolExecutor 实例。
     *
     * @param poolName 外部传入的线程池名称（忽略大小写与首尾空格）
     * @return 对应的 ThreadPoolExecutor
     * @throws BizException 名称为空或不存在时抛出 404
     */
    private ThreadPoolExecutor requirePool(String poolName) {
        String normalized = normalizePoolName(poolName);
        ThreadPoolExecutor executor = normalized == null ? null : pools.get(normalized);
        if (executor == null) {
            throw new BizException(404, "线程池不存在: " + poolName);
        }
        return executor;
    }

    private String normalizePoolName(String poolName) {
        return poolName == null ? null : poolName.trim().toLowerCase();
    }
}
