package com.pulsemsg.config;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.pulsemsg.entity.MsgTemplate;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.util.Optional;

/**
 * 本地一级缓存（Caffeine）配置类。
 *
 * <p>value 使用 Optional&lt;MsgTemplate&gt; 包装，因为 Caffeine 不允许存 null：
 * getIfPresent 返回 null 表示 L1 未命中；返回 Optional.empty() 表示命中空值占位（防穿透）。
 */
@Configuration
public class CacheConfig {

    /**
     * 注册消息模板本地 L1 缓存 Bean。
     *
     * <p>参数说明：
     * 1. maximumSize=1000：模板总量有限，上限 1000 条防止堆内存膨胀；
     * 2. expireAfterWrite=5min：短 TTL 兜底，降低多实例场景下的本地缓存脏读窗口；
     * 3. recordStats：开启命中率统计，便于验收与观测。
     *
     * @return Caffeine 本地缓存实例
     */
    @Bean
    public Cache<String, Optional<MsgTemplate>> templateLocalCache() {
        return Caffeine.newBuilder()
                .initialCapacity(64)
                .maximumSize(1000)
                .expireAfterWrite(Duration.ofMinutes(5))
                .recordStats()
                .build();
    }
}
