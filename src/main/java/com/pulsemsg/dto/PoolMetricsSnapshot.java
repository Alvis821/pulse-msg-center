package com.pulsemsg.dto;

import lombok.Builder;
import lombok.Data;

/**
 * 隔离线程池实时运行状态与累计指标快照。
 */
@Data
@Builder
public class PoolMetricsSnapshot {

    /** 线程池标识（high / normal） */
    private String poolName;

    /** 当前生效的拒绝策略名称（CallerRunsPolicy / AbortPolicy） */
    private String rejectionPolicy;

    /** 核心线程数 */
    private int corePoolSize;

    /** 最大线程数 */
    private int maxPoolSize;

    /** 非核心线程空闲存活时间（秒） */
    private long keepAliveSeconds;

    /** 当前活跃执行中的线程数 */
    private int activeCount;

    /** 当前池中实际线程总数 */
    private int poolSize;

    /** 历史峰值线程数 */
    private int largestPoolSize;

    /** 当前阻塞队列中排队等待的任务数 */
    private int queueSize;

    /** 阻塞队列剩余可用容量 */
    private int queueRemainingCapacity;

    /** JVM 线程池累计已执行完成的任务数 */
    private long completedTaskCount;

    /** 累计提交任务数（LongAdder） */
    private long submittedCount;

    /** 累计执行成功任务数（LongAdder） */
    private long succeededCount;

    /** 累计执行失败或超时任务数（LongAdder） */
    private long failedCount;

    /** 累计触发拒绝策略次数（LongAdder） */
    private long rejectedCount;

    /** 线程池是否已进入关闭状态 */
    private boolean shutdown;
}
