package com.pulsemsg.reliability;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.core.metadata.TableInfoHelper;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.pulsemsg.cache.TemplateCacheService;
import com.pulsemsg.common.Result;
import com.pulsemsg.controller.MockSmsController;
import com.pulsemsg.dto.MockSmsConfigReq;
import com.pulsemsg.dto.MockSmsSendReq;
import com.pulsemsg.entity.MsgTemplate;
import com.pulsemsg.mapper.MsgTemplateMapper;
import org.apache.ibatis.builder.MapperBuilderAssistant;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.http.ResponseEntity;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 针对第三方复测揪出的可靠性边界 Bug 的专项回归测试：
 * 1. 模板多级缓存大小写归一化（防小写查库建缓存后停用大写编码残留脏缓存）；
 * 2. MockSmsController 下游按 bizMsgId 幂等回执（仅缓存 200 成功回执、不缓存 503 失败）。
 */
class ReliabilityRegressionTest {

    @BeforeAll
    static void initLambdaCache() {
        MybatisConfiguration config = new MybatisConfiguration();
        MapperBuilderAssistant assistant = new MapperBuilderAssistant(config, "");
        TableInfoHelper.initTableInfo(assistant, MsgTemplate.class);
    }

    @Test
    @SuppressWarnings("unchecked")
    void shouldNormalizeTemplateCodeCaseAcrossCacheReadAndEvict() {
        Cache<String, Optional<MsgTemplate>> localCache = Caffeine.newBuilder().maximumSize(100).build();
        StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
        ValueOperations<String, String> valueOps = mock(ValueOperations.class);
        when(redisTemplate.opsForValue()).thenReturn(valueOps);
        when(valueOps.get(anyString())).thenReturn(null);
        when(valueOps.setIfAbsent(anyString(), anyString(), any(Duration.class))).thenReturn(true);

        MsgTemplateMapper mapper = mock(MsgTemplateMapper.class);
        MsgTemplate enabled = new MsgTemplate();
        enabled.setTemplateCode("AUTH_LOGIN_CODE");
        enabled.setStatus(1);

        MsgTemplate disabled = new MsgTemplate();
        disabled.setTemplateCode("AUTH_LOGIN_CODE");
        disabled.setStatus(0);

        when(mapper.selectOne(any())).thenReturn(enabled, disabled);

        TemplateCacheService cacheService = new TemplateCacheService(
                localCache, redisTemplate, mapper, new ObjectMapper()
        );

        // 1. 传入小写编码查询，实际应归一化为大写键缓存
        MsgTemplate first = cacheService.getByCode("auth_login_code");
        assertEquals(1, first.getStatus());
        assertNotNull(localCache.getIfPresent("AUTH_LOGIN_CODE"));

        // 2. 后台停用后按大写编码 evict，必须把同一个规范键清掉
        cacheService.evict("AUTH_LOGIN_CODE");
        verify(redisTemplate).delete(eq("pulse:tpl:AUTH_LOGIN_CODE"));

        // 3. 再次传小写编码查询，不得读到旧的 status=1，必须回源拿到最新 status=0
        MsgTemplate second = cacheService.getByCode("auth_login_code");
        assertEquals(0, second.getStatus());
    }

    @Test
    void shouldDeduplicateSuccessfulBizMsgIdAtDownstreamGatewayWithoutCaching503Failures() {
        MockSmsController controller = new MockSmsController();
        MockSmsConfigReq zeroDelay = new MockSmsConfigReq();
        zeroDelay.setDelayMs(0L);
        zeroDelay.setFailRate(1.0);
        controller.updateConfig(zeroDelay);

        MockSmsSendReq req = new MockSmsSendReq();
        req.setBizMsgId("TIMEOUT-IDEM-001");
        req.setPhone("13900001111");
        req.setContent("验证码 666888");

        // 1. 首次遇 503 失败不得写入幂等缓存
        ResponseEntity<Result<Map<String, Object>>> failResp = controller.send(req);
        assertEquals(503, failResp.getStatusCode().value());

        // 2. 下游恢复后重试成功，获得回执 providerMsgId，successCount = 1
        zeroDelay.setFailRate(0.0);
        controller.updateConfig(zeroDelay);
        ResponseEntity<Result<Map<String, Object>>> firstOk = controller.send(req);
        assertEquals(200, firstOk.getStatusCode().value());
        String firstProviderId = (String) firstOk.getBody().getData().get("providerMsgId");

        // 3. 模拟客户端 3s 读超时后 MQ 重投同一 bizMsgId：返回同一 providerMsgId，successCount 仍严格为 1
        ResponseEntity<Result<Map<String, Object>>> retryOk = controller.send(req);
        assertEquals(200, retryOk.getStatusCode().value());
        assertEquals(firstProviderId, retryOk.getBody().getData().get("providerMsgId"));

        Map<String, Object> stats = controller.stats().getData();
        assertEquals(1L, stats.get("successCount"));
        assertEquals(1L, stats.get("failCount"));
        assertEquals(1L, stats.get("idempotentHitCount"));
    }
}
