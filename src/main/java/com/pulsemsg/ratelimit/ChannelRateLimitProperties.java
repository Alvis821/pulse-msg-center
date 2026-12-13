package com.pulsemsg.ratelimit;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 下游渠道令牌桶限流配置（映射 application.yml 中的 pulse.channel-rate-limit 前缀）。
 *
 * <p>按渠道 Tag（SMS / EMAIL / WEBHOOK）分别配置桶容量与每秒匀速补充速率，
 * 保护三方短信网关/SMTP 服务器不被突发消费流量打爆。
 */
@Data
@Component
@ConfigurationProperties(prefix = "pulse.channel-rate-limit")
public class ChannelRateLimitProperties {

    /** 是否启用下游渠道令牌桶限流（默认开启） */
    private boolean enabled = true;

    /** 令牌桶 Key 空闲过期时间（毫秒，默认 60 秒） */
    private long ttlMs = 60_000L;

    /** 各渠道令牌桶规格映射（Key 为大写渠道 Tag：SMS / EMAIL / WEBHOOK） */
    private Map<String, BucketSpec> channels = defaultChannels();

    private static Map<String, BucketSpec> defaultChannels() {
        Map<String, BucketSpec> map = new LinkedHashMap<>();
        map.put("SMS", new BucketSpec(200, 100.0));
        map.put("EMAIL", new BucketSpec(20, 10.0));
        map.put("WEBHOOK", new BucketSpec(30, 20.0));
        return map;
    }

    /**
     * 按渠道 Tag 获取对应令牌桶配置（忽略大小写；未配置返回 null 表示该渠道不限流）。
     *
     * @param channelTag 渠道 Tag（SMS / EMAIL / WEBHOOK）
     * @return 对应令牌桶配置，未配置时返回 null
     */
    public BucketSpec getBucket(String channelTag) {
        if (!enabled || !StringUtils.hasText(channelTag) || channels == null) {
            return null;
        }
        String key = channelTag.trim().toUpperCase();
        BucketSpec spec = channels.get(key);
        if (spec != null) {
            return spec;
        }
        return channels.get(channelTag.trim().toLowerCase());
    }

    @Data
    public static class BucketSpec {
        /** 桶最大容量（允许的最大瞬时突发流量） */
        private int capacity;
        /** 每秒补充的令牌数（稳态 QPS 上限） */
        private double refillRate;

        public BucketSpec() {
        }

        public BucketSpec(int capacity, double refillRate) {
            this.capacity = capacity;
            this.refillRate = refillRate;
        }
    }
}
