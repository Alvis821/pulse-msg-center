package com.pulsemsg.outbox;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.core.metadata.TableInfoHelper;
import com.pulsemsg.entity.LocalMessage;
import com.pulsemsg.mapper.LocalMessageMapper;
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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * OutboxRelayScheduler 满批连扫、Broker 全败快退与批次数上限单元测试。
 */
class OutboxRelaySchedulerTest {

    private LocalMessageMapper localMessageMapper;
    private OutboxMessageService outboxMessageService;
    private StringRedisTemplate stringRedisTemplate;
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
        ValueOperations<String, String> valueOps = mock(ValueOperations.class);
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
    void shouldDrainMultipleBatchesWithinOneLockCycleUntilBelowBatchSize() {
        when(localMessageMapper.selectList(any()))
                .thenReturn(buildBatch(OutboxRelayScheduler.BATCH_SIZE), buildBatch(25));
        when(outboxMessageService.relaySingle(any())).thenReturn(true);

        scheduler.relayPendingMessages();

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
}
