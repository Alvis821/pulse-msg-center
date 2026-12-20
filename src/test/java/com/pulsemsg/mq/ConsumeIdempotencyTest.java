package com.pulsemsg.mq;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.core.metadata.TableInfoHelper;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.pulsemsg.channel.ChannelSender;
import com.pulsemsg.channel.ChannelSenderFactory;
import com.pulsemsg.common.enums.ChannelType;
import com.pulsemsg.common.enums.RecordStatus;
import com.pulsemsg.entity.SendRecord;
import com.pulsemsg.mapper.SendRecordMapper;
import com.pulsemsg.mapper.SendTaskMapper;
import com.pulsemsg.ratelimit.ChannelRateLimitProperties;
import com.pulsemsg.ratelimit.RedisLuaRateLimiter;
import org.apache.ibatis.builder.MapperBuilderAssistant;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

/**
 * 消费端三层防重幂等闭环 + 下游令牌桶联动测试（真 Docker Redis 分布式锁/完成态缓存 + 10 并发防双发短信验证）。
 */
class ConsumeIdempotencyTest {

    private LettuceConnectionFactory connectionFactory;
    private StringRedisTemplate redisTemplate;
    private ConsumeIdempotencyGuard guard;
    private SendRecordMapper sendRecordMapper;
    private SendTaskMapper sendTaskMapper;
    private RedisLuaRateLimiter rateLimiter;
    private ChannelRateLimitProperties rateLimitProperties;
    private ChannelSenderFactory channelSenderFactory;
    private ChannelSender channelSender;
    private ObjectMapper objectMapper;
    private TransactionTemplate transactionTemplate;
    private MessageConsumeDispatcher dispatcher;
    private final List<String> createdBizMsgIds = new ArrayList<>();

    @BeforeAll
    static void initMyBatisPlusLambdaCache() {
        TableInfoHelper.initTableInfo(new MapperBuilderAssistant(new MybatisConfiguration(), ""), SendRecord.class);
    }

    @BeforeEach
    void setUp() {
        RedisStandaloneConfiguration config = new RedisStandaloneConfiguration("127.0.0.1", 6379);
        connectionFactory = new LettuceConnectionFactory(config);
        connectionFactory.afterPropertiesSet();
        redisTemplate = new StringRedisTemplate(connectionFactory);
        redisTemplate.afterPropertiesSet();

        guard = new ConsumeIdempotencyGuard(redisTemplate);
        sendRecordMapper = mock(SendRecordMapper.class);
        sendTaskMapper = mock(SendTaskMapper.class);
        rateLimiter = mock(RedisLuaRateLimiter.class);
        rateLimitProperties = new ChannelRateLimitProperties();
        objectMapper = new ObjectMapper();

        channelSenderFactory = mock(ChannelSenderFactory.class);
        channelSender = mock(ChannelSender.class);
        when(channelSenderFactory.getSender(anyInt())).thenReturn(channelSender);

        when(rateLimiter.tryAcquireChannelToken(anyString(), anyInt(), anyDouble(), anyInt(), anyLong()))
                .thenReturn(true);

        transactionTemplate = mock(TransactionTemplate.class);
        doAnswer(inv -> {
            java.util.function.Consumer<TransactionStatus> action = inv.getArgument(0);
            action.accept(mock(TransactionStatus.class));
            return null;
        }).when(transactionTemplate).executeWithoutResult(any());

        dispatcher = new MessageConsumeDispatcher(
                objectMapper,
                sendRecordMapper,
                sendTaskMapper,
                guard,
                rateLimiter,
                rateLimitProperties,
                channelSenderFactory,
                transactionTemplate
        );
    }

    @AfterEach
    void tearDown() {
        for (String bizMsgId : createdBizMsgIds) {
            redisTemplate.delete("pulse:msg:done:" + bizMsgId);
            redisTemplate.delete("pulse:msg:lock:" + bizMsgId);
        }
        createdBizMsgIds.clear();
        if (connectionFactory != null) {
            connectionFactory.destroy();
        }
    }

    private String uniqueBizMsgId(String prefix) {
        String id = prefix + "_" + UUID.randomUUID().toString().replace("-", "").substring(0, 10);
        createdBizMsgIds.add(id);
        return id;
    }

    private String payloadJson(String bizMsgId) throws Exception {
        MqMessagePayload payload = MqMessagePayload.builder()
                .bizMsgId(bizMsgId)
                .taskId(99L)
                .templateCode("AUTH_LOGIN_CODE")
                .channelType(ChannelType.MOCK_SMS.getCode())
                .priority(1)
                .receiver("13800138000")
                .renderedTitle("")
                .renderedContent("验证码 123456")
                .build();
        return objectMapper.writeValueAsString(payload);
    }

    @Test
    void testLayer1DoneCacheSkipsDbAndDownstream() throws Exception {
        String bizMsgId = uniqueBizMsgId("L1");
        guard.markDone(bizMsgId);

        dispatcher.consume(payloadJson(bizMsgId), "HIGH");

        verify(sendRecordMapper, never()).selectOne(any());
        verify(channelSender, never()).send(any());
        verify(sendTaskMapper, never()).incrementSuccessCount(anyLong());
    }

    @Test
    void testLayer2Concurrent10ThreadsSendOnlyOnceAndOthersRetryLater() throws Exception {
        String bizMsgId = uniqueBizMsgId("L2CONC");
        String json = payloadJson(bizMsgId);

        SendRecord initRecord = new SendRecord();
        initRecord.setBizMsgId(bizMsgId);
        initRecord.setStatus(RecordStatus.INIT.getCode());
        when(sendRecordMapper.selectOne(any())).thenReturn(initRecord);
        when(sendRecordMapper.update(isNull(), any())).thenReturn(1);

        // 模拟下游发送耗时 200ms，制造真实并发抢锁窗口
        AtomicInteger downstreamCalls = new AtomicInteger(0);
        doAnswer(inv -> {
            downstreamCalls.incrementAndGet();
            Thread.sleep(200);
            return null;
        }).when(channelSender).send(any());

        int threads = 10;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        AtomicInteger okCount = new AtomicInteger(0);
        AtomicInteger retryThrownCount = new AtomicInteger(0);

        try {
            for (int i = 0; i < threads; i++) {
                pool.submit(() -> {
                    ready.countDown();
                    try {
                        start.await(5, TimeUnit.SECONDS);
                        dispatcher.consume(json, "HIGH");
                        okCount.incrementAndGet();
                    } catch (RuntimeException e) {
                        retryThrownCount.incrementAndGet();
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
        } finally {
            pool.shutdownNow();
        }

        // 核心并发幂等断言：10 并发仅 1 次真发下游；其余 9 个必须抛异常走 RECONSUME_LATER，绝不假成功吞消息
        assertEquals(1, downstreamCalls.get(), "10 并发重复投递下游只能被调用 1 次");
        assertEquals(1, okCount.get(), "首轮只能有 1 个抢锁线程成功消费");
        assertEquals(9, retryThrownCount.get(), "其余 9 个未抢到锁线程必须抛异常触发延迟重试");
        assertTrue(guard.isDone(bizMsgId), "消费成功后必须已写入 Redis 完成态缓存");
        assertFalse(Boolean.TRUE.equals(redisTemplate.hasKey("pulse:msg:lock:" + bizMsgId)), "finally 必须已释放并发防重锁");

        // 模拟 RocketMQ 重投之前被弹回的重复消息：应全部在第 1 层 isDone 静默幂等跳过，零 DB/零下游调用
        reset(sendRecordMapper);
        dispatcher.consume(json, "HIGH");
        assertEquals(1, downstreamCalls.get(), "重投后下游调用总数仍必须为 1");
        verify(sendRecordMapper, never()).selectOne(any());
    }

    @Test
    void testLayer3DbConfirmedSuccessBackfillsDoneCacheAndReleasesLock() throws Exception {
        String bizMsgId = uniqueBizMsgId("L3DB");
        // Redis 无 done 缓存，但 DB 已是 SUCCESS(1)
        SendRecord successRecord = new SendRecord();
        successRecord.setBizMsgId(bizMsgId);
        successRecord.setStatus(RecordStatus.SUCCESS.getCode());
        when(sendRecordMapper.selectOne(any())).thenReturn(successRecord);

        dispatcher.consume(payloadJson(bizMsgId), "NORMAL");

        verify(channelSender, never()).send(any());
        assertTrue(guard.isDone(bizMsgId), "DB 查出已成功时必须回填 Redis 完成态缓存");
        assertFalse(Boolean.TRUE.equals(redisTemplate.hasKey("pulse:msg:lock:" + bizMsgId)), "锁必须在 finally 中释放");
    }

    @Test
    void testChannelTokenBucketThrottleThrowsRetryAndReleasesLock() throws Exception {
        String bizMsgId = uniqueBizMsgId("THROTTLE");
        SendRecord initRecord = new SendRecord();
        initRecord.setBizMsgId(bizMsgId);
        initRecord.setStatus(RecordStatus.INIT.getCode());
        when(sendRecordMapper.selectOne(any())).thenReturn(initRecord);
        when(rateLimiter.tryAcquireChannelToken(anyString(), anyInt(), anyDouble(), anyInt(), anyLong()))
                .thenReturn(false);

        assertThrows(RuntimeException.class, () -> dispatcher.consume(payloadJson(bizMsgId), "NORMAL"));

        // 被令牌桶限流时：未调下游、未改 send_record、未写 done、锁已释放可供下次重试抢占
        verify(channelSender, never()).send(any());
        verify(sendRecordMapper, never()).update(any(), any());
        assertFalse(guard.isDone(bizMsgId));
        assertFalse(Boolean.TRUE.equals(redisTemplate.hasKey("pulse:msg:lock:" + bizMsgId)));
    }

    @Test
    void testRedisOutageDegradesGracefullyToDbLayer() throws Exception {
        String bizMsgId = uniqueBizMsgId("DEGRADE");
        StringRedisTemplate brokenRedis = mock(StringRedisTemplate.class);
        when(brokenRedis.hasKey(anyString())).thenThrow(new RuntimeException("Redis down"));
        when(brokenRedis.opsForValue()).thenThrow(new RuntimeException("Redis down"));

        ConsumeIdempotencyGuard degradedGuard = new ConsumeIdempotencyGuard(brokenRedis);
        MessageConsumeDispatcher degradedDispatcher = new MessageConsumeDispatcher(
                objectMapper,
                sendRecordMapper,
                sendTaskMapper,
                degradedGuard,
                rateLimiter,
                rateLimitProperties,
                channelSenderFactory,
                transactionTemplate
        );

        SendRecord initRecord = new SendRecord();
        initRecord.setBizMsgId(bizMsgId);
        initRecord.setStatus(RecordStatus.INIT.getCode());
        when(sendRecordMapper.selectOne(any())).thenReturn(initRecord);
        when(sendRecordMapper.update(isNull(), any())).thenReturn(1);

        // Redis 宕机时应降级到第 3 层 DB 状态机正常发完且不抛异常
        assertDoesNotThrow(() -> degradedDispatcher.consume(payloadJson(bizMsgId), "HIGH"));
        verify(sendTaskMapper, times(1)).incrementSuccessCount(99L);
        verify(brokenRedis, never()).execute(any(), anyList(), any());
    }

    @Test
    void testFailedTerminalRecordSkipsDownstreamAndDoesNotPoisonDoneCacheForReplay() throws Exception {
        String bizMsgId = uniqueBizMsgId("FAILED_TERM");
        SendRecord failedRecord = new SendRecord();
        failedRecord.setBizMsgId(bizMsgId);
        failedRecord.setStatus(RecordStatus.FAILED.getCode());
        when(sendRecordMapper.selectOne(any())).thenReturn(failedRecord);

        // 迟到的重复 MQ 消息遇到已进死信的 FAILED(2) 记录：绝不可发下游，且绝不可写 done 缓存阻断后续人工重放
        dispatcher.consume(payloadJson(bizMsgId), "HIGH");

        verify(channelSender, never()).send(any());
        verify(sendRecordMapper, never()).update(any(), any());
        assertFalse(guard.isDone(bizMsgId), "FAILED 终态不得写入 done 缓存，否则死信重放会被第 1 层静默跳过");
        assertFalse(Boolean.TRUE.equals(redisTemplate.hasKey("pulse:msg:lock:" + bizMsgId)));
    }
}
