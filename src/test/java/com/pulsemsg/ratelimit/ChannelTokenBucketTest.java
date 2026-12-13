package com.pulsemsg.ratelimit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 下游渠道令牌桶 Lua 限流实弹测试（直连真 Docker Redis 7，验证突发放行、匀速补充、20 并发原子抢令牌与 TTL 清理）。
 */
class ChannelTokenBucketTest {

    private LettuceConnectionFactory connectionFactory;
    private StringRedisTemplate redisTemplate;
    private RedisLuaRateLimiter rateLimiter;
    private final List<String> createdKeys = new ArrayList<>();

    @BeforeEach
    void setUp() {
        RedisStandaloneConfiguration config = new RedisStandaloneConfiguration("127.0.0.1", 6379);
        connectionFactory = new LettuceConnectionFactory(config);
        connectionFactory.afterPropertiesSet();
        redisTemplate = new StringRedisTemplate(connectionFactory);
        redisTemplate.afterPropertiesSet();
        rateLimiter = new RedisLuaRateLimiter(redisTemplate);
    }

    @AfterEach
    void tearDown() {
        for (String key : createdKeys) {
            redisTemplate.delete(key);
        }
        createdKeys.clear();
        if (connectionFactory != null) {
            connectionFactory.destroy();
        }
    }

    private String uniqueChannelTag(String prefix) {
        String tag = prefix + "_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8).toUpperCase();
        createdKeys.add("pulse:rl:channel:" + tag);
        return tag;
    }

    @Test
    void testBurstConsumeAndRejectWithTtl() {
        String tag = uniqueChannelTag("BURST");
        // 容量 3，极低补充速率 0.01/s：连续 3 次突发应全部放行，第 4 次被拒
        assertTrue(rateLimiter.tryAcquireChannelToken(tag, 3, 0.01, 1, 30_000L));
        assertTrue(rateLimiter.tryAcquireChannelToken(tag, 3, 0.01, 1, 30_000L));
        assertTrue(rateLimiter.tryAcquireChannelToken(tag, 3, 0.01, 1, 30_000L));
        assertFalse(rateLimiter.tryAcquireChannelToken(tag, 3, 0.01, 1, 30_000L));

        Long ttl = redisTemplate.getExpire("pulse:rl:channel:" + tag, TimeUnit.MILLISECONDS);
        assertNotNull(ttl);
        assertTrue(ttl > 0 && ttl <= 30_000L, "令牌桶 Key 应设置有效 PEXPIRE, ttl=" + ttl);
    }

    @Test
    void testLazyRefillAfterElapsedTime() throws InterruptedException {
        String tag = uniqueChannelTag("REFILL");
        // 容量 2，每秒补充 2 个令牌（500ms 补 1 个）
        assertTrue(rateLimiter.tryAcquireChannelToken(tag, 2, 2.0, 1, 30_000L));
        assertTrue(rateLimiter.tryAcquireChannelToken(tag, 2, 2.0, 1, 30_000L));
        assertFalse(rateLimiter.tryAcquireChannelToken(tag, 2, 2.0, 1, 30_000L));

        // 等待 1.15s，桶内应按 2/s 懒惰补充至封顶 2 个令牌
        Thread.sleep(1150);
        assertTrue(rateLimiter.tryAcquireChannelToken(tag, 2, 2.0, 1, 30_000L));
        assertTrue(rateLimiter.tryAcquireChannelToken(tag, 2, 2.0, 1, 30_000L));
        assertFalse(rateLimiter.tryAcquireChannelToken(tag, 2, 2.0, 1, 30_000L));
    }

    @Test
    void test20ThreadsAtomicGrab5Tokens() throws InterruptedException {
        String tag = uniqueChannelTag("CONC");
        int threads = 20;
        int capacity = 5;

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        AtomicInteger allowed = new AtomicInteger(0);
        AtomicInteger blocked = new AtomicInteger(0);

        try {
            for (int i = 0; i < threads; i++) {
                pool.submit(() -> {
                    ready.countDown();
                    try {
                        start.await(5, TimeUnit.SECONDS);
                        if (rateLimiter.tryAcquireChannelToken(tag, capacity, 0.01, 1, 30_000L)) {
                            allowed.incrementAndGet();
                        } else {
                            blocked.incrementAndGet();
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        done.countDown();
                    }
                });
            }
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            start.countDown();
            assertTrue(done.await(10, TimeUnit.SECONDS));

            assertEquals(capacity, allowed.get(), "20 并发抢 5 令牌必须严格只放行 5 个");
            assertEquals(threads - capacity, blocked.get(), "其余 15 个必须精准拦截");
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void testUnlimitedParametersPassThrough() {
        assertTrue(rateLimiter.tryAcquireChannelToken("", 10, 5.0, 1, 30_000L));
        assertTrue(rateLimiter.tryAcquireChannelToken("SMS", 0, 5.0, 1, 30_000L));
        assertTrue(rateLimiter.tryAcquireChannelToken("SMS", 10, 0.0, 1, 30_000L));
        assertTrue(rateLimiter.tryAcquireChannelToken("SMS", 10, 5.0, 0, 30_000L));
    }
}
