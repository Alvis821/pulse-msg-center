package com.pulsemsg.executor;

import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

/**
 * 隔离线程池高并发运行指标采集器（基于 ConcurrentHashMap + LongAdder）。
 *
 * <p>高并发写多读少场景下，使用 LongAdder 分段 Cell[] 散列累加替代 AtomicLong，
 * 避免多线程竞争同一热点变量导致 CAS 自旋空转。
 */
@Component
public class PoolMetricsCollector {

    private final ConcurrentHashMap<String, PoolCounter> counters = new ConcurrentHashMap<>();

    /**
     * 记录指定线程池收到一次任务提交。
     *
     * <p>主要处理流程：
     * 1. 若 poolName 为 null，直接返回避免 ConcurrentHashMap 报 NPE；
     * 2. 通过 counterOf(poolName) 获取或原子初始化 PoolCounter；
     * 3. 调用 submitted.increment()。
     *
     * @param poolName 线程池名称（high / normal）
     */
    public void recordSubmitted(String poolName) {
        if (!StringUtils.hasText(poolName)) return;
        counterOf(poolName).submitted.increment();
    }

    /**
     * 记录指定线程池一次任务执行成功。
     *
     * <p>主要处理流程：
     * 1. 若 poolName 为 null，直接返回；
     * 2. 对对应池的 succeeded LongAdder 执行自增。
     *
     * @param poolName 线程池名称
     */
    public void recordSucceeded(String poolName) {
        if (!StringUtils.hasText(poolName)) return;
        counterOf(poolName).succeeded.increment();
    }

    /**
     * 记录指定线程池一次任务执行失败或超时。
     *
     * <p>主要处理流程：
     * 1. 若 poolName 为 null，直接返回；
     * 2. 对对应池的 failed LongAdder 执行自增。
     *
     * @param poolName 线程池名称
     */
    public void recordFailed(String poolName) {
        if (!StringUtils.hasText(poolName)) return;
        counterOf(poolName).failed.increment();
    }

    /**
     * 记录指定线程池触发一次拒绝策略。
     *
     * <p>主要处理流程：
     * 1. 若 poolName 为 null，直接返回；
     * 2. 对对应池的 rejected LongAdder 执行自增。
     *
     * @param poolName 线程池名称
     */
    public void recordRejected(String poolName) {
        if (!StringUtils.hasText(poolName)) return;
        counterOf(poolName).rejected.increment();
    }

    /**
     * 获取指定线程池累计提交数（不存在时返回 0，读操作不创建空条目）。
     *
     * @param poolName 线程池名称
     * @return 累计提交数
     */
    public long getSubmitted(String poolName) {
        if (!StringUtils.hasText(poolName)) return 0L;
        PoolCounter counter = counters.get(poolName);
        return counter == null ? 0L : counter.submitted.sum();
    }

    /**
     * 获取指定线程池累计成功数。
     *
     * @param poolName 线程池名称
     * @return 累计成功数
     */
    public long getSucceeded(String poolName) {
        if (!StringUtils.hasText(poolName)) return 0L;
        PoolCounter counter = counters.get(poolName);
        return counter == null ? 0L : counter.succeeded.sum();
    }

    /**
     * 获取指定线程池累计失败数。
     *
     * @param poolName 线程池名称
     * @return 累计失败数
     */
    public long getFailed(String poolName) {
        if (!StringUtils.hasText(poolName)) return 0L;
        PoolCounter counter = counters.get(poolName);
        return counter == null ? 0L : counter.failed.sum();
    }

    /**
     * 获取指定线程池累计触发拒绝策略次数。
     *
     * @param poolName 线程池名称
     * @return 累计拒绝次数
     */
    public long getRejected(String poolName) {
        if (!StringUtils.hasText(poolName)) return 0L;
        PoolCounter counter = counters.get(poolName);
        return counter == null ? 0L : counter.rejected.sum();
    }

    private PoolCounter counterOf(String poolName) {
        return counters.computeIfAbsent(poolName, k -> new PoolCounter());
    }

    private static final class PoolCounter {
        private final LongAdder submitted = new LongAdder();
        private final LongAdder succeeded = new LongAdder();
        private final LongAdder failed = new LongAdder();
        private final LongAdder rejected = new LongAdder();
    }
}
