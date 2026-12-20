package com.pulsemsg.reliability;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.baomidou.mybatisplus.core.metadata.TableInfoHelper;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.pulsemsg.cache.TemplateCacheService;
import com.pulsemsg.chain.FilterContext;
import com.pulsemsg.chain.ParamRenderFilter;
import com.pulsemsg.common.BizException;
import com.pulsemsg.common.Result;
import com.pulsemsg.controller.MockSmsController;
import com.pulsemsg.dto.MessageBatchSendReq;
import com.pulsemsg.dto.MockSmsConfigReq;
import com.pulsemsg.dto.MockSmsSendReq;
import com.pulsemsg.dto.TemplateCreateReq;
import com.pulsemsg.dto.TemplateUpdateReq;
import com.pulsemsg.entity.MsgTemplate;
import com.pulsemsg.entity.SendRecord;
import com.pulsemsg.mapper.MsgTemplateMapper;
import com.pulsemsg.mapper.SendRecordMapper;
import com.pulsemsg.service.MessageSendServiceImpl;
import com.pulsemsg.service.TemplateServiceImpl;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import org.apache.ibatis.builder.MapperBuilderAssistant;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.http.ResponseEntity;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 核心可靠性边界专项回归测试：
 * 1. 模板多级缓存大小写归一化（防小写查库建缓存后停用大写编码残留脏缓存）；
 * 2. MockSmsController 下游按 bizMsgId 幂等回执（仅缓存 200 成功回执、不缓存 503 失败）。
 */
class ReliabilityRegressionTest {

    @BeforeAll
    static void initLambdaCache() {
        MybatisConfiguration config = new MybatisConfiguration();
        MapperBuilderAssistant assistant = new MapperBuilderAssistant(config, "");
        TableInfoHelper.initTableInfo(assistant, MsgTemplate.class);
        TableInfoHelper.initTableInfo(assistant, SendRecord.class);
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

    @Test
    void shouldValidateRateLimitRuleFieldsAndEnforceTemplateVersionOptimisticLock() {
        MsgTemplateMapper mapper = mock(MsgTemplateMapper.class);
        TemplateCacheService cacheService = mock(TemplateCacheService.class);
        TemplateServiceImpl service = new TemplateServiceImpl(mapper, new ObjectMapper(), cacheService);

        TemplateCreateReq badFieldReq = new TemplateCreateReq();
        badFieldReq.setTemplateCode("TEST_TPL");
        badFieldReq.setName("测试");
        badFieldReq.setChannelType(1);
        badFieldReq.setPriority(1);
        badFieldReq.setContentTemplate("正文 ${code}");

        // 1. 拼错字段名、非整数类型、负数、短窗口半截配置均应拦 400
        badFieldReq.setRateLimitRule("{\"window_sec\":60,\"maxCount\":1}");
        assertEquals(400, assertThrows(BizException.class, () -> service.create(badFieldReq)).getCode());

        badFieldReq.setRateLimitRule("{\"windowSec\":\"abc\",\"maxCount\":1}");
        assertEquals(400, assertThrows(BizException.class, () -> service.create(badFieldReq)).getCode());

        badFieldReq.setRateLimitRule("{\"windowSec\":-5,\"maxCount\":1}");
        assertEquals(400, assertThrows(BizException.class, () -> service.create(badFieldReq)).getCode());

        badFieldReq.setRateLimitRule("{\"windowSec\":60}");
        assertEquals(400, assertThrows(BizException.class, () -> service.create(badFieldReq)).getCode());

        // 2. 更新模板：过期 version 拦 409、空白正文拦 400、空请求 {} 不空耗 version
        MsgTemplate existing = new MsgTemplate();
        existing.setId(7L);
        existing.setTemplateCode("AUTH_LOGIN_CODE");
        existing.setVersion(3);
        when(mapper.selectOne(any())).thenReturn(existing);

        TemplateUpdateReq staleReq = new TemplateUpdateReq();
        staleReq.setName("新名称");
        staleReq.setVersion(2);
        assertEquals(409, assertThrows(BizException.class,
                () -> service.updateByCode(" auth_login_code ", staleReq)).getCode());

        TemplateUpdateReq blankContentReq = new TemplateUpdateReq();
        blankContentReq.setContentTemplate("   ");
        assertEquals(400, assertThrows(BizException.class,
                () -> service.updateByCode("AUTH_LOGIN_CODE", blankContentReq)).getCode());

        TemplateUpdateReq emptyReq = new TemplateUpdateReq();
        emptyReq.setVersion(3);
        assertSame(existing, service.updateByCode("AUTH_LOGIN_CODE", emptyReq));
        verify(mapper, never()).update(any(), any());
    }

    @Test
    void shouldTrimWebhookReceiverAndEnforceBatchReceiverMaxSizeAndAlignRecordQuerySort() {
        // 1. ParamRenderFilter 必须原地 trim 接收人，防止加空格绕过下游频控 Key
        ParamRenderFilter filter = new ParamRenderFilter();
        MsgTemplate webhookTpl = new MsgTemplate();
        webhookTpl.setChannelType(3);
        webhookTpl.setStatus(1);
        webhookTpl.setTitleTemplate("告警");
        webhookTpl.setContentTemplate("详情");

        FilterContext ctx = FilterContext.builder()
                .template(webhookTpl)
                .receiver("  ops-robot-key  ")
                .build();
        filter.doFilter(ctx);
        assertFalse(ctx.isBlocked());
        assertEquals("ops-robot-key", ctx.getReceiver());

        // 2. MessageBatchSendReq 元素超过 128 字符必须在 Bean Validation 层拦 400，防落库报 500
        Validator validator = Validation.buildDefaultValidatorFactory().getValidator();
        MessageBatchSendReq batchReq = new MessageBatchSendReq();
        batchReq.setTemplateCode("AUTH_LOGIN_CODE");
        batchReq.setReceivers(List.of("13900000001", "x".repeat(129)));
        assertFalse(validator.validate(batchReq).isEmpty());

        // 3. pageRecords 按 templateCode + status 查询时自动大写归一并按 created_at DESC 命中 idx_tpl_status_created
        SendRecordMapper recordMapper = mock(SendRecordMapper.class);
        when(recordMapper.selectPage(any(), any())).thenAnswer(inv -> inv.getArgument(0));
        MessageSendServiceImpl sendService = new MessageSendServiceImpl(
                mock(TemplateCacheService.class),
                null,
                null,
                recordMapper,
                null,
                null,
                null
        );
        Page<SendRecord> page = sendService.pageRecords(null, " auth_login_code ", 2, null, 1, 20);
        assertNotNull(page);
        @SuppressWarnings("unchecked")
        ArgumentCaptor<LambdaQueryWrapper<SendRecord>> wrapperCaptor = ArgumentCaptor.forClass(LambdaQueryWrapper.class);
        verify(recordMapper).selectPage(any(), wrapperCaptor.capture());
        String sqlSegment = wrapperCaptor.getValue().getCustomSqlSegment();
        assertTrue(sqlSegment.contains("ORDER BY created_at DESC,id DESC"), "实际 SQL 片段: " + sqlSegment);
    }
}
