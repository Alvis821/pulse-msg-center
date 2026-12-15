package com.pulsemsg.outbox;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.core.metadata.TableInfoHelper;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.pulsemsg.common.Result;
import com.pulsemsg.controller.MonitorController;
import com.pulsemsg.entity.LocalMessage;
import com.pulsemsg.executor.ChannelThreadPoolManager;
import com.pulsemsg.mapper.LocalMessageMapper;
import com.pulsemsg.mapper.SendRecordMapper;
import com.pulsemsg.mapper.SendTaskMapper;
import com.pulsemsg.mq.MessageProducer;
import org.apache.ibatis.builder.MapperBuilderAssistant;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.data.redis.core.script.RedisScript;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * OutboxRelayScheduler 满批连扫、锁 TTL 余量、全败快退与 Outbox 可观测指标单元测试。
 */
class OutboxRelaySchedulerTest {

    private LocalMessageMapper localMessageMapper;
    private OutboxMessageService outboxMessageService;
    private StringRedisTemplate stringRedisTemplate;
    private ValueOperations<String, String> valueOps;
    private OutboxRelayScheduler scheduler;

    @BeforeAll
    static void initLambdaCache() {
        MybatisConfiguration config = new MybatisConfiguration();
        MapperBuilderAssistant assistant = new MapperBuilderAssistant(config, "");
        TableInfoHelper.initTableInfo(assistant, LocalMessage.class);
    }

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        localMessageMapper = mock(LocalMessageMapper.class);
        outboxMessageService = mock(OutboxMessageService.class);
        stringRedisTemplate = mock(StringRedisTemplate.class);
        valueOps = mock(ValueOperations.class);
        when(stringRedisTemplate.opsForValue()).thenReturn(valueOps);
        when(valueOps.setIfAbsent(anyString(), anyString(), any(Duration.class))).thenReturn(true);
        scheduler = new OutboxRelayScheduler(localMessageMapper, outboxMessageService, stringRedisTemplate);
    }

    private List<LocalMessage> buildBatch(int count) {
        List<LocalMessage> list = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            LocalMessage m = new LocalMessage();
            m.setId((long) i + 1);
            m.setBizMsgId("BIZ-" + i);
            list.add(m);
        }
        return list;
    }

    @Test
    @SuppressWarnings("unchecked")
    void shouldDrainMultipleBatchesWithinOneLockCycleAndUse30sLockTtl() {
        // 校验锁 TTL(30s) 严格大于 10s 软超时预算 + 单次 syncSend 最坏阻塞耗时 9s(3s × 3)
        assertTrue(OutboxRelayScheduler.LOCK_TTL_SECONDS * 1000L
                > OutboxRelayScheduler.MAX_ROUND_DURATION_MS + 9_000L);

        when(localMessageMapper.selectList(any()))
                .thenReturn(buildBatch(OutboxRelayScheduler.BATCH_SIZE), buildBatch(25));
        when(outboxMessageService.relaySingle(any())).thenReturn(true);

        scheduler.relayPendingMessages();

        verify(valueOps, times(1)).setIfAbsent(
                anyString(), anyString(), eq(Duration.ofSeconds(OutboxRelayScheduler.LOCK_TTL_SECONDS)));
        verify(localMessageMapper, times(2)).selectList(any());
        verify(outboxMessageService, times(125)).relaySingle(any());
        verify(stringRedisTemplate, times(1)).execute(any(RedisScript.class), anyList(), any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void shouldStopImmediatelyWhenEntireBatchFailsToAvoidHammeringDeadBroker() {
        when(localMessageMapper.selectList(any())).thenReturn(buildBatch(OutboxRelayScheduler.BATCH_SIZE));
        when(outboxMessageService.relaySingle(any())).thenReturn(false);

        scheduler.relayPendingMessages();

        verify(localMessageMapper, times(1)).selectList(any());
        verify(outboxMessageService, times(OutboxRelayScheduler.BATCH_SIZE)).relaySingle(any());
        verify(stringRedisTemplate, times(1)).execute(any(RedisScript.class), anyList(), any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void shouldCapDrainAtMaxBatchesPerRound() {
        when(localMessageMapper.selectList(any())).thenReturn(buildBatch(OutboxRelayScheduler.BATCH_SIZE));
        when(outboxMessageService.relaySingle(any())).thenReturn(true);

        scheduler.relayPendingMessages();

        verify(localMessageMapper, times(OutboxRelayScheduler.MAX_BATCHES_PER_ROUND)).selectList(any());
        verify(outboxMessageService, times(OutboxRelayScheduler.MAX_BATCHES_PER_ROUND * OutboxRelayScheduler.BATCH_SIZE))
                .relaySingle(any());
        verify(stringRedisTemplate, times(1)).execute(any(RedisScript.class), anyList(), any());
    }

    @Test
    void shouldThrottleDropWarnByTimeWindowAndExposeOutboxMetricsViaMonitorController() {
        OutboxMessageService realService = new OutboxMessageService(
                mock(SendTaskMapper.class),
                mock(SendRecordMapper.class),
                localMessageMapper,
                mock(MessageProducer.class),
                new ObjectMapper()
        );
        try {
            // 1. 校验 5 秒时间窗 CAS 限频日志：首次放行，窗口内拦截，满 5 秒后放行下一窗口
            long t0 = 100_000L;
            assertTrue(realService.tryAcquireDropWarnWindow(t0));
            assertFalse(realService.tryAcquireDropWarnWindow(t0 + 1_000L));
            assertFalse(realService.tryAcquireDropWarnWindow(t0 + OutboxMessageService.DROP_WARN_INTERVAL_MS - 1));
            assertTrue(realService.tryAcquireDropWarnWindow(t0 + OutboxMessageService.DROP_WARN_INTERVAL_MS));

            // 2. 校验 MonitorController 真正暴露了 afterCommitDroppedCount 与线程池指标
            MonitorController controller = new MonitorController(mock(ChannelThreadPoolManager.class), realService);
            Result<Map<String, Object>> resp = controller.getOutboxMetrics();
            assertEquals(200, resp.getCode());
            assertEquals("outbox-after-commit", resp.getData().get("poolName"));
            assertEquals(0L, resp.getData().get("afterCommitDroppedCount"));
            assertEquals(8, resp.getData().get("corePoolSize"));
            assertEquals(16, resp.getData().get("maxPoolSize"));
        } finally {
            realService.shutdown();
        }
    }
}
