package com.pulsemsg.executor;

import com.pulsemsg.common.BizException;
import com.pulsemsg.dto.PoolConfigUpdateReq;
import com.pulsemsg.dto.PoolMetricsSnapshot;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/**
 * JUC 双隔离线程池管理器并发单元测试（覆盖隔离性、双拒绝策略、动态调参顺序、超时防双记账与优雅停机）。
 */
class ChannelThreadPoolManagerTest {

    private ChannelThreadPoolManager createSmallManager(long taskTimeoutSec, long shutdownAwaitSec) {
        ThreadPoolProperties props = new ThreadPoolProperties();
        props.setTaskTimeoutSeconds(taskTimeoutSec);
        props.setShutdownAwaitSeconds(shutdownAwaitSec);
        props.setHigh(new ThreadPoolProperties.PoolSpec(1, 1, 1, 60L));
        props.setNormal(new ThreadPoolProperties.PoolSpec(1, 2, 2, 60L));
        return new ChannelThreadPoolManager(props, new PoolMetricsCollector());
    }

    @Test
    void testPoolIsolationAndCustomThreadNaming() throws Exception {
        ChannelThreadPoolManager manager = createSmallManager(5, 5);
        try {
            AtomicReference<String> highThreadName = new AtomicReference<>();
            AtomicBoolean highIsDaemon = new AtomicBoolean(true);
            AtomicReference<String> normalThreadName = new AtomicReference<>();

            // 先用 4 个长阻塞任务把 normal(max=2, queue=2) 彻底占满
            CountDownLatch normalStarted = new CountDownLatch(2);
            CountDownLatch releaseNormal = new CountDownLatch(1);
            List<Thread> callers = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                Thread t = new Thread(() -> manager.executeNormal(() -> {
                    normalThreadName.compareAndSet(null, Thread.currentThread().getName());
                    normalStarted.countDown();
                    try {
                        releaseNormal.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }));
                t.start();
                callers.add(t);
            }
            assertTrue(normalStarted.await(3, TimeUnit.SECONDS), "normal 池工作线程应全部启动占满");

            // 普通池完全阻塞期间，高优池依然毫秒级畅通执行，且线程名与非守护属性符合约定
            long start = System.currentTimeMillis();
            manager.executeHigh(() -> {
                highThreadName.set(Thread.currentThread().getName());
                highIsDaemon.set(Thread.currentThread().isDaemon());
            });
            long cost = System.currentTimeMillis() - start;

            assertTrue(cost < 500, "高优池不应受普通池占满阻塞, cost=" + cost);
            assertNotNull(highThreadName.get());
            assertTrue(highThreadName.get().startsWith("pulse-high-worker-"), "实际线程名: " + highThreadName.get());
            assertFalse(highIsDaemon.get(), "工作线程应为非守护线程以支持停机排空");

            releaseNormal.countDown();
            for (Thread t : callers) {
                t.join(3000);
            }
            assertNotNull(normalThreadName.get());
            assertTrue(normalThreadName.get().startsWith("pulse-normal-worker-"), "实际线程名: " + normalThreadName.get());
        } finally {
            manager.shutdownGracefully();
        }
    }

    @Test
    void testNormalPoolAbortPolicyWhenFull() throws Exception {
        ChannelThreadPoolManager manager = createSmallManager(5, 5);
        try {
            // normal(core=1, max=2, queue=2) 最多容纳 2 运行 + 2 排队 = 4 个任务
            CountDownLatch workersRunning = new CountDownLatch(2);
            CountDownLatch release = new CountDownLatch(1);
            List<Thread> holders = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                Thread t = new Thread(() -> manager.executeNormal(() -> {
                    workersRunning.countDown();
                    try {
                        release.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }));
                t.start();
                holders.add(t);
            }
            assertTrue(workersRunning.await(3, TimeUnit.SECONDS));
            // 等待另外 2 个任务稳稳进入队列（最多等 1s）
            long deadline = System.currentTimeMillis() + 1000;
            while (manager.getPoolMetrics("normal").getQueueSize() < 2 && System.currentTimeMillis() < deadline) {
                Thread.sleep(20);
            }
            assertEquals(2, manager.getPoolMetrics("normal").getQueueSize(), "普通池队列应已填满 2 个任务");

            // 第 5 个任务必须立刻触发自定义 AbortPolicy 抛 RejectedExecutionException
            assertThrows(RejectedExecutionException.class, () -> manager.executeNormal(() -> {}));

            release.countDown();
            for (Thread t : holders) {
                t.join(3000);
            }

            PoolMetricsSnapshot snap = manager.getPoolMetrics("normal");
            assertEquals(5L, snap.getSubmittedCount());
            assertEquals(4L, snap.getSucceededCount());
            assertEquals(1L, snap.getRejectedCount());
            assertEquals(0L, snap.getFailedCount());
        } finally {
            manager.shutdownGracefully();
        }
    }

    @Test
    void testHighPoolCallerRunsBackpressureWhenFull() throws Exception {
        ChannelThreadPoolManager manager = createSmallManager(5, 5);
        try {
            // high(core=1, max=1, queue=1) 最多容纳 1 运行 + 1 排队 = 2 个任务
            CountDownLatch workerRunning = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            List<Thread> holders = new ArrayList<>();
            for (int i = 0; i < 2; i++) {
                Thread t = new Thread(() -> manager.executeHigh(() -> {
                    workerRunning.countDown();
                    try {
                        release.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }));
                t.start();
                holders.add(t);
            }
            assertTrue(workerRunning.await(3, TimeUnit.SECONDS));
            long deadline = System.currentTimeMillis() + 1000;
            while (manager.getPoolMetrics("high").getQueueSize() < 1 && System.currentTimeMillis() < deadline) {
                Thread.sleep(20);
            }
            assertEquals(1, manager.getPoolMetrics("high").getQueueSize(), "高优池队列应已填满 1 个任务");

            // 第 3 个任务应触发 CallerRunsPolicy：直接在当前测试线程同步执行，不抛拒绝异常也不丢任务
            String callerName = Thread.currentThread().getName();
            AtomicReference<String> actualRunner = new AtomicReference<>();
            manager.executeHigh(() -> actualRunner.set(Thread.currentThread().getName()));

            assertEquals(callerName, actualRunner.get(), "高优池满时应回退到调用线程同步执行");

            release.countDown();
            for (Thread t : holders) {
                t.join(3000);
            }

            PoolMetricsSnapshot snap = manager.getPoolMetrics("high");
            assertEquals(3L, snap.getSubmittedCount());
            assertEquals(3L, snap.getSucceededCount());
            assertEquals(1L, snap.getRejectedCount(), "回压事件也应计入 rejectedCount 供监控感知");
        } finally {
            manager.shutdownGracefully();
        }
    }

    @Test
    void testDynamicConfigUpdateOrderAndValidation() {
        ChannelThreadPoolManager manager = createSmallManager(5, 5);
        try {
            // 初始 normal: core=1, max=2 -> 扩容跨过旧 max（core=6 > oldMax=2）必须先调 max 再调 core
            PoolConfigUpdateReq growReq = new PoolConfigUpdateReq();
            growReq.setCorePoolSize(6);
            growReq.setMaxPoolSize(10);
            growReq.setKeepAliveSeconds(120L);
            PoolMetricsSnapshot grown = manager.updatePoolConfig("NORMAL", growReq);
            assertEquals(6, grown.getCorePoolSize());
            assertEquals(10, grown.getMaxPoolSize());
            assertEquals(120L, grown.getKeepAliveSeconds());

            // 缩容跨过旧 core（max=4 < oldCore=6）必须先调 core 再调 max，否则 JDK 必抛 IllegalArgumentException
            PoolConfigUpdateReq shrinkReq = new PoolConfigUpdateReq();
            shrinkReq.setCorePoolSize(2);
            shrinkReq.setMaxPoolSize(4);
            PoolMetricsSnapshot shrunk = manager.updatePoolConfig("normal", shrinkReq);
            assertEquals(2, shrunk.getCorePoolSize());
            assertEquals(4, shrunk.getMaxPoolSize());

            // 仅改 max 且小于当前 core -> 抛 400
            PoolConfigUpdateReq badReq = new PoolConfigUpdateReq();
            badReq.setMaxPoolSize(1);
            BizException badEx = assertThrows(BizException.class, () -> manager.updatePoolConfig("normal", badReq));
            assertEquals(400, badEx.getCode());

            // 未知线程池名 -> 抛 404
            BizException notFoundEx = assertThrows(BizException.class, () -> manager.getPoolMetrics("unknown"));
            assertEquals(404, notFoundEx.getCode());
        } finally {
            manager.shutdownGracefully();
        }
    }

    @Test
    void testExceptionPropagationAndTimeoutSingleFailureCounting() {
        ChannelThreadPoolManager manager = createSmallManager(1, 5);
        try {
            // 1. 业务 RuntimeException 原样透传（供 RocketMQ 捕获重试），failedCount +1
            IllegalStateException expected = new IllegalStateException("downstream 503");
            IllegalStateException actual = assertThrows(IllegalStateException.class,
                    () -> manager.executeNormal(() -> {
                        throw expected;
                    }));
            assertSame(expected, actual);
            assertEquals(1L, manager.getPoolMetrics("normal").getFailedCount());

            // 2. 超时被 cancel(true) 中断时，AtomicBoolean CAS 应保证 failedCount 只加 1 次而非 2 次
            assertThrows(RuntimeException.class, () -> manager.executeNormal(() -> {
                try {
                    Thread.sleep(3000);
                } catch (InterruptedException e) {
                    throw new RuntimeException("interrupted", e);
                }
            }));
            // 稍等工作线程收尾，确认没有二次加数
            try {
                Thread.sleep(100);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            assertEquals(2L, manager.getPoolMetrics("normal").getFailedCount(), "超时取消不应触发重复记账");
        } finally {
            manager.shutdownGracefully();
        }
    }

    @Test
    void testGracefulShutdownDrainsInFlightAndRejectsAfterShutdown() throws Exception {
        ChannelThreadPoolManager manager = createSmallManager(5, 5);
        AtomicBoolean taskCompleted = new AtomicBoolean(false);
        CountDownLatch started = new CountDownLatch(1);

        Thread caller = new Thread(() -> manager.executeHigh(() -> {
            started.countDown();
            try {
                Thread.sleep(300);
                taskCompleted.set(true);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }));
        caller.start();
        assertTrue(started.await(2, TimeUnit.SECONDS));

        // 触发优雅停机：应等待进行中的 300ms 任务自然执行完而不是粗暴杀掉
        manager.shutdownGracefully();
        caller.join(3000);

        assertTrue(taskCompleted.get(), "优雅停机应排空正在执行的存量任务");
        assertTrue(manager.getPoolMetrics("high").isShutdown());
        assertTrue(manager.getPoolMetrics("normal").isShutdown());

        // 关机后再提交高优任务：自定义 CallerRunsPolicy 必须抛 RejectedExecutionException，不能静默吞掉导致 Future.get 死等
        long start = System.currentTimeMillis();
        assertThrows(RejectedExecutionException.class, () -> manager.executeHigh(() -> {}));
        assertTrue(System.currentTimeMillis() - start < 500, "关机后提交高优任务应立刻抛异常而非超时死等");
    }
}
