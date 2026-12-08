package com.pulsemsg.ratelimit;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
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
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Day 5 Redis ZSet + Lua 滑动窗口频控集成测试（直连本地 Redis 127.0.0.1:6379）。
 *
 * <p>重点验证：短窗口拦截不污染 ZSet、滑窗过期自动恢复、24h 日上限独立返回码、20 线程并发原子性零超发。
 */
class RedisLuaRateLimiterTest {

    private static LettuceConnectionFactory connectionFactory;
    private static StringRedisTemplate redisTemplate;
    private static RedisLuaRateLimiter rateLimiter;
    private static boolean redisAvailable;

    @BeforeAll
    static void initRedis() {
        RedisStandaloneConfiguration config = new RedisStandaloneConfiguration("127.0.0.1", 6379);
        connectionFactory = new LettuceConnectionFactory(config);
        connectionFactory.afterPropertiesSet();
        redisTemplate = new StringRedisTemplate(connectionFactory);
        redisTemplate.afterPropertiesSet();
        rateLimiter = new RedisLuaRateLimiter(redisTemplate);
        try {
            String pong = redisTemplate.getConnectionFactory().getConnection().ping();
            redisAvailable = "PONG".equalsIgnoreCase(pong);
        } catch (Exception e) {
            redisAvailable = false;
        }
    }

    @AfterAll
    static void closeRedis() {
        if (connectionFactory != null) {
            connectionFactory.destroy();
        }
    }

    private String uniqueReceiver() {
        return "test_" + UUID.randomUUID().toString().substring(0, 8);
    }

    private void cleanKey(String templateCode, String receiver) {
        redisTemplate.delete("pulse:rl:user:" + templateCode + ":" + receiver);
    }

    @Test
    void shouldHandleInvalidOrEmptyInputSafelyWithoutNpe() {
        RateLimitRule rule = new RateLimitRule(60, 1, 10);
        assertEquals(UserRateLimitResult.ALLOWED, rateLimiter.tryAcquireUserQuota(null, "13900000001", rule));
        assertEquals(UserRateLimitResult.ALLOWED, rateLimiter.tryAcquireUserQuota("AUTH", "   ", rule));
        assertEquals(UserRateLimitResult.ALLOWED, rateLimiter.tryAcquireUserQuota("AUTH", "13900000001", null));
        assertEquals(UserRateLimitResult.ALLOWED,
                rateLimiter.tryAcquireUserQuota("AUTH", "13900000001", new RateLimitRule(0, 0, 0)));
    }

    @Test
    void shouldEnforceShortWindowAndRecoverAfterSlide() throws InterruptedException {
        Assumptions.assumeTrue(redisAvailable, "本地 Redis (127.0.0.1:6379) 未启动，跳过真实 Lua 集成测试");

        String tpl = "DAY5_SHORT_TEST";
        String receiver = uniqueReceiver();
        RateLimitRule rule = new RateLimitRule(1, 2, 10); // 1秒最多2次
        try {
            assertEquals(UserRateLimitResult.ALLOWED, rateLimiter.tryAcquireUserQuota(tpl, receiver, rule));
            assertEquals(UserRateLimitResult.ALLOWED, rateLimiter.tryAcquireUserQuota(tpl, receiver, rule));
            // 第3次必须触发短窗口拦截
            assertEquals(UserRateLimitResult.SHORT_WINDOW_EXCEEDED, rateLimiter.tryAcquireUserQuota(tpl, receiver, rule));

            // 关键断言：被拦请求绝不能 ZADD，ZSet 成员数严格等于 2
            Long size = redisTemplate.opsForZSet().zCard("pulse:rl:user:" + tpl + ":" + receiver);
            assertEquals(2L, size);

            // 等待 1.15 秒让短窗口滑出，应该自动恢复放行
            Thread.sleep(1150);
            assertEquals(UserRateLimitResult.ALLOWED, rateLimiter.tryAcquireUserQuota(tpl, receiver, rule));
        } finally {
            cleanKey(tpl, receiver);
        }
    }

    @Test
    void shouldEnforceDailyLimitIndependentlyWithoutPollutingZSet() throws InterruptedException {
        Assumptions.assumeTrue(redisAvailable, "本地 Redis (127.0.0.1:6379) 未启动，跳过真实 Lua 集成测试");

        String tpl = "DAY5_DAILY_TEST";
        String receiver = uniqueReceiver();
        RateLimitRule rule = new RateLimitRule(1, 2, 3); // 1秒最多2次，模拟日窗口5秒最多3次
        long simulatedDailyWindowMs = 5000L;
        try {
            // 第 1 秒发 2 次放行
            assertEquals(UserRateLimitResult.ALLOWED,
                    rateLimiter.tryAcquireUserQuota(tpl, receiver, rule, simulatedDailyWindowMs));
            assertEquals(UserRateLimitResult.ALLOWED,
                    rateLimiter.tryAcquireUserQuota(tpl, receiver, rule, simulatedDailyWindowMs));

            // 滑过 1 秒短窗口，第 3 次放行（命中日上限临界 3/3）
            Thread.sleep(1150);
            assertEquals(UserRateLimitResult.ALLOWED,
                    rateLimiter.tryAcquireUserQuota(tpl, receiver, rule, simulatedDailyWindowMs));

            // 再次发第 4 次：短窗口内只有 1 次（<2），但日窗口已满 3 次（>=3），必须精准返回 DAILY_LIMIT_EXCEEDED
            assertEquals(UserRateLimitResult.DAILY_LIMIT_EXCEEDED,
                    rateLimiter.tryAcquireUserQuota(tpl, receiver, rule, simulatedDailyWindowMs));

            // 关键断言：ZSet 成员严格锁定在 dailyMax=3，不会因拦截继续增长
            Long size = redisTemplate.opsForZSet().zCard("pulse:rl:user:" + tpl + ":" + receiver);
            assertEquals(3L, size);
        } finally {
            cleanKey(tpl, receiver);
        }
    }

    @Test
    void shouldGuaranteeAtomicityUnder20ConcurrentThreads() throws Exception {
        Assumptions.assumeTrue(redisAvailable, "本地 Redis (127.0.0.1:6379) 未启动，跳过真实 Lua 集成测试");

        String tpl = "DAY5_CONCURRENT_TEST";
        String receiver = uniqueReceiver();
        RateLimitRule rule = new RateLimitRule(10, 3, 10); // 10秒内只允许3次
        int threads = 20;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger allowed = new AtomicInteger(0);
        AtomicInteger blocked = new AtomicInteger(0);

        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    try {
                        start.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    UserRateLimitResult res = rateLimiter.tryAcquireUserQuota(tpl, receiver, rule);
                    if (res == UserRateLimitResult.ALLOWED) {
                        allowed.incrementAndGet();
                    } else if (res == UserRateLimitResult.SHORT_WINDOW_EXCEEDED) {
                        blocked.incrementAndGet();
                    }
                }));
            }
            ready.await();
            start.countDown(); // 20 线程同一毫秒同时冲刺
            for (Future<?> f : futures) {
                f.get();
            }

            assertEquals(3, allowed.get(), "20 并发抢 3 个配额必须严格只放行 3 次（零超发）");
            assertEquals(17, blocked.get(), "其余 17 次必须全部触发短窗口拦截");
            Long size = redisTemplate.opsForZSet().zCard("pulse:rl:user:" + tpl + ":" + receiver);
            assertEquals(3L, size, "ZSet 成员数必须严格等于 3（同毫秒 member 拼 UUID 不被覆盖）");
        } finally {
            pool.shutdownNow();
            cleanKey(tpl, receiver);
        }
    }
}
