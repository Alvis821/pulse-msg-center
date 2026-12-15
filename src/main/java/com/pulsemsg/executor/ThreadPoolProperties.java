package com.pulsemsg.executor;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

/**
 * 隔离线程池配置属性（映射 application.yml 中的 pulse.pool 前缀）。
 *
 * <p>高优实时池与普通批量池独立配置核心/最大线程数与有界队列容量，
 * 支持单测直接构造自定义小规格实例验证队列打满与拒绝策略。
 */
@Data
@Component
@ConfigurationProperties(prefix = "pulse.pool")
public class ThreadPoolProperties {

    /** 单条消费任务等待执行完成的最大超时时间（秒） */
    private long taskTimeoutSeconds = 10L;

    /** 应用优雅停机时等待线程池排空存量任务的最大时长（秒） */
    private long shutdownAwaitSeconds = 15L;

    /** 高优实时通道线程池配置（验证码 / 紧急告警；总槽位 max 16 + queue 8 = 24 < 消费线程 32，确保扩容与 CallerRunsPolicy 可达） */
    private PoolSpec high = new PoolSpec(8, 16, 8, 60L);

    /** 普通批量通道线程池配置（营销推广 / 常规通知） */
    private PoolSpec normal = new PoolSpec(4, 8, 16, 60L);

    @Data
    public static class PoolSpec {
        private int corePoolSize;
        private int maxPoolSize;
        private int queueCapacity;
        private long keepAliveSeconds;

        public PoolSpec() {
        }

        public PoolSpec(int corePoolSize, int maxPoolSize, int queueCapacity, long keepAliveSeconds) {
            this.corePoolSize = corePoolSize;
            this.maxPoolSize = maxPoolSize;
            this.queueCapacity = queueCapacity;
            this.keepAliveSeconds = keepAliveSeconds;
        }
    }
}
