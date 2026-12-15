package com.pulsemsg.service;

import com.pulsemsg.cache.TemplateCacheService;
import com.pulsemsg.chain.FilterChainExecutor;
import com.pulsemsg.channel.ChannelSender;
import com.pulsemsg.channel.ChannelSenderFactory;
import com.pulsemsg.common.enums.ChannelType;
import com.pulsemsg.common.enums.Priority;
import com.pulsemsg.common.enums.RecordStatus;
import com.pulsemsg.config.HttpClientConfig;
import com.pulsemsg.dto.MessageSendReq;
import com.pulsemsg.dto.MessageSendResp;
import com.pulsemsg.entity.MsgTemplate;
import com.pulsemsg.entity.SendRecord;
import com.pulsemsg.entity.SendTask;
import com.pulsemsg.executor.ThreadPoolProperties;
import com.pulsemsg.mapper.SendRecordMapper;
import com.pulsemsg.mapper.SendTaskMapper;
import com.pulsemsg.mq.HighPriorityConsumer;
import com.pulsemsg.mq.MqMessagePayload;
import com.pulsemsg.mq.NormalBatchConsumer;
import com.pulsemsg.outbox.OutboxMessageService;
import com.pulsemsg.ratelimit.RedisLuaRateLimiter;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.client.RestClient;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 验证 V1 同步模式走 ChannelSenderFactory 多渠道路由、高低优消费线程与池槽位数学配比、以及 HttpClientConfig 升级。
 */
class MessageSendServiceV1StrategyTest {

    private TemplateCacheService templateCacheService;
    private FilterChainExecutor filterChainExecutor;
    private SendTaskMapper sendTaskMapper;
    private SendRecordMapper sendRecordMapper;
    private OutboxMessageService outboxMessageService;
    private ChannelSenderFactory channelSenderFactory;
    private RedisLuaRateLimiter redisLuaRateLimiter;
    private MessageSendServiceImpl service;

    @BeforeEach
    void setUp() {
        templateCacheService = mock(TemplateCacheService.class);
        filterChainExecutor = mock(FilterChainExecutor.class);
        sendTaskMapper = mock(SendTaskMapper.class);
        sendRecordMapper = mock(SendRecordMapper.class);
        outboxMessageService = mock(OutboxMessageService.class);
        channelSenderFactory = mock(ChannelSenderFactory.class);
        redisLuaRateLimiter = mock(RedisLuaRateLimiter.class);

        service = new MessageSendServiceImpl(
                templateCacheService,
                filterChainExecutor,
                sendTaskMapper,
                sendRecordMapper,
                outboxMessageService,
                channelSenderFactory,
                redisLuaRateLimiter
        );
        // 显式切到 V1 同步直发模式
        ReflectionTestUtils.setField(service, "asyncEnabled", false);

        doAnswer(inv -> {
            SendTask t = inv.getArgument(0);
            t.setId(100L);
            return 1;
        }).when(sendTaskMapper).insert(any(SendTask.class));
        when(sendRecordMapper.insert(any(SendRecord.class))).thenReturn(1);
    }

    @Test
    void shouldRouteV1SyncSendThroughChannelSenderFactoryForEmailAndWebhook() {
        MsgTemplate emailTpl = new MsgTemplate();
        emailTpl.setTemplateCode("SYS_ALERT_EMAIL");
        emailTpl.setChannelType(ChannelType.EMAIL.getCode());
        emailTpl.setPriority(Priority.HIGH.getCode());
        emailTpl.setTitleTemplate("告警标题");
        emailTpl.setContentTemplate("告警内容");
        emailTpl.setStatus(1);
        when(templateCacheService.getByCode("SYS_ALERT_EMAIL")).thenReturn(emailTpl);

        doAnswer(inv -> {
            com.pulsemsg.chain.FilterContext ctx = inv.getArgument(0);
            ctx.setRenderedTitle("【告警】订单服务异常");
            ctx.setRenderedContent("连接超时");
            return null;
        }).when(filterChainExecutor).execute(any());

        ChannelSender emailSender = mock(ChannelSender.class);
        when(channelSenderFactory.getSender(ChannelType.EMAIL.getCode())).thenReturn(emailSender);

        MessageSendReq req = new MessageSendReq();
        req.setBizMsgId("V1-EMAIL-001");
        req.setTemplateCode("SYS_ALERT_EMAIL");
        req.setReceiver("ops@example.com");
        req.setParams(Map.of("service", "order"));

        MessageSendResp resp = service.sendSingle(req);

        assertEquals(1, resp.getSuccessCount());
        assertEquals(0, resp.getFailCount());
        assertEquals(RecordStatus.SUCCESS.getCode(), resp.getResults().get(0).getStatus());

        ArgumentCaptor<MqMessagePayload> captor = ArgumentCaptor.forClass(MqMessagePayload.class);
        verify(emailSender, times(1)).send(captor.capture());
        assertEquals("V1-EMAIL-001", captor.getValue().getBizMsgId());
        assertEquals(ChannelType.EMAIL.getCode(), captor.getValue().getChannelType());
        assertEquals("ops@example.com", captor.getValue().getReceiver());
        assertEquals("【告警】订单服务异常", captor.getValue().getRenderedTitle());
        assertEquals("连接超时", captor.getValue().getRenderedContent());
    }

    @Test
    void shouldMarkRecordFailedWhenV1ChannelSenderThrows() {
        MsgTemplate webhookTpl = new MsgTemplate();
        webhookTpl.setTemplateCode("AGENT_ALERT_WEBHOOK");
        webhookTpl.setChannelType(ChannelType.WEBHOOK.getCode());
        webhookTpl.setPriority(Priority.HIGH.getCode());
        webhookTpl.setStatus(1);
        when(templateCacheService.getByCode("AGENT_ALERT_WEBHOOK")).thenReturn(webhookTpl);

        doAnswer(inv -> {
            com.pulsemsg.chain.FilterContext ctx = inv.getArgument(0);
            ctx.setRenderedTitle("告警");
            ctx.setRenderedContent("详情");
            return null;
        }).when(filterChainExecutor).execute(any());

        ChannelSender webhookSender = mock(ChannelSender.class);
        doThrow(new IllegalStateException("Webhook 业务码非 0")).when(webhookSender).send(any());
        when(channelSenderFactory.getSender(ChannelType.WEBHOOK.getCode())).thenReturn(webhookSender);

        MessageSendReq req = new MessageSendReq();
        req.setBizMsgId("V1-WEBHOOK-001");
        req.setTemplateCode("AGENT_ALERT_WEBHOOK");
        req.setReceiver("https://open.feishu.cn/open-apis/bot/v2/hook/demo");

        MessageSendResp resp = service.sendSingle(req);

        assertEquals(0, resp.getSuccessCount());
        assertEquals(1, resp.getFailCount());
        assertEquals(RecordStatus.FAILED.getCode(), resp.getResults().get(0).getStatus());
    }

    @Test
    void shouldEnsureConsumerConcurrencyExceedsPoolTotalSlotsAndUseJdkHttpClient() {
        ThreadPoolProperties props = new ThreadPoolProperties();
        RocketMQMessageListener highAnn = HighPriorityConsumer.class.getAnnotation(RocketMQMessageListener.class);
        RocketMQMessageListener normalAnn = NormalBatchConsumer.class.getAnnotation(RocketMQMessageListener.class);

        assertNotNull(highAnn);
        assertNotNull(normalAnn);

        // 校验：消费线程数 > maxPoolSize + queueCapacity，确保非核心扩容与拒绝策略在洪峰下数学可达
        int highTotalSlots = props.getHigh().getMaxPoolSize() + props.getHigh().getQueueCapacity();
        int normalTotalSlots = props.getNormal().getMaxPoolSize() + props.getNormal().getQueueCapacity();
        assertTrue(highAnn.consumeThreadNumber() > highTotalSlots,
                "高优消费线程数(" + highAnn.consumeThreadNumber() + ") 必须大于 high 池总槽位(" + highTotalSlots + ")");
        assertTrue(normalAnn.consumeThreadNumber() > normalTotalSlots,
                "普通消费线程数(" + normalAnn.consumeThreadNumber() + ") 必须大于 normal 池总槽位(" + normalTotalSlots + ")");

        // 校验 HttpClientConfig 成功构建基于 JDK 21 原生 HttpClient 的 RestClient
        RestClient client = new HttpClientConfig().restClient();
        assertNotNull(client);
    }

    @Test
    void shouldReleaseUserRateLimitQuotaWhenV2OutboxTransactionFails() {
        ReflectionTestUtils.setField(service, "asyncEnabled", true);

        MsgTemplate smsTpl = new MsgTemplate();
        smsTpl.setTemplateCode("AUTH_LOGIN_CODE");
        smsTpl.setChannelType(ChannelType.MOCK_SMS.getCode());
        smsTpl.setPriority(Priority.HIGH.getCode());
        smsTpl.setStatus(1);
        when(templateCacheService.getByCode("AUTH_LOGIN_CODE")).thenReturn(smsTpl);

        doAnswer(inv -> {
            com.pulsemsg.chain.FilterContext ctx = inv.getArgument(0);
            ctx.setRenderedTitle("");
            ctx.setRenderedContent("验证码 123456");
            ctx.setRateLimitAcquired(true);
            return null;
        }).when(filterChainExecutor).execute(any());

        doThrow(new DuplicateKeyException("Duplicate biz_msg_id"))
                .when(outboxMessageService).saveAndScheduleDispatch(any(), any(), any());

        MessageSendReq req = new MessageSendReq();
        req.setBizMsgId("DUP-MSG-001");
        req.setTemplateCode("AUTH_LOGIN_CODE");
        req.setReceiver("13911112222");

        assertThrows(DuplicateKeyException.class, () -> service.sendSingle(req));
        verify(redisLuaRateLimiter, times(1))
                .releaseUserQuota(eq("AUTH_LOGIN_CODE"), eq("13911112222"), anyString());
    }

    @Test
    void shouldReleaseUserRateLimitQuotaWhenV1InsertFails() {
        MsgTemplate smsTpl = new MsgTemplate();
        smsTpl.setTemplateCode("AUTH_LOGIN_CODE");
        smsTpl.setChannelType(ChannelType.MOCK_SMS.getCode());
        smsTpl.setPriority(Priority.HIGH.getCode());
        smsTpl.setStatus(1);
        when(templateCacheService.getByCode("AUTH_LOGIN_CODE")).thenReturn(smsTpl);

        doAnswer(inv -> {
            com.pulsemsg.chain.FilterContext ctx = inv.getArgument(0);
            ctx.setRenderedTitle("");
            ctx.setRenderedContent("验证码 123456");
            ctx.setRateLimitAcquired(true);
            return null;
        }).when(filterChainExecutor).execute(any());

        when(sendRecordMapper.insert(any(SendRecord.class)))
                .thenThrow(new DuplicateKeyException("Duplicate biz_msg_id"));

        MessageSendReq req = new MessageSendReq();
        req.setBizMsgId("DUP-V1-001");
        req.setTemplateCode("AUTH_LOGIN_CODE");
        req.setReceiver("13911113333");

        assertThrows(DuplicateKeyException.class, () -> service.sendSingle(req));
        verify(redisLuaRateLimiter, times(1))
                .releaseUserQuota(eq("AUTH_LOGIN_CODE"), eq("13911113333"), anyString());
    }
}
