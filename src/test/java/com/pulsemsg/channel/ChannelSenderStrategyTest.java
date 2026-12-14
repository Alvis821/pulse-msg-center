package com.pulsemsg.channel;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pulsemsg.common.enums.ChannelType;
import com.pulsemsg.dto.MockSmsSendReq;
import com.pulsemsg.mq.MqMessagePayload;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.client.RestClient;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

/**
 * Day 12 多渠道策略工厂与 3 个具体发送器（MockSMS / 真实 SMTP 邮件 / 飞书与钉钉 Webhook）单元测试。
 */
class ChannelSenderStrategyTest {

    private RestClient mockRestClient(ArgumentCaptor<String> urlCaptor,
                                      ArgumentCaptor<Object> bodyCaptor,
                                      String responseBody) {
        RestClient restClient = mock(RestClient.class);
        RestClient.RequestBodyUriSpec uriSpec = mock(RestClient.RequestBodyUriSpec.class);
        RestClient.RequestBodySpec bodySpec = mock(RestClient.RequestBodySpec.class);
        RestClient.ResponseSpec responseSpec = mock(RestClient.ResponseSpec.class);

        when(restClient.post()).thenReturn(uriSpec);
        when(uriSpec.uri(urlCaptor.capture())).thenReturn(bodySpec);
        when(bodySpec.contentType(any(MediaType.class))).thenReturn(bodySpec);
        when(bodySpec.body(bodyCaptor.capture())).thenReturn(bodySpec);
        when(bodySpec.retrieve()).thenReturn(responseSpec);
        when(responseSpec.toBodilessEntity()).thenReturn(ResponseEntity.ok().build());
        when(responseSpec.body(String.class)).thenReturn(responseBody);
        return restClient;
    }

    @Test
    void testFactoryRoutingAndDuplicateRegistrationFailFast() {
        ChannelSender sms = mock(ChannelSender.class);
        ChannelSender email = mock(ChannelSender.class);
        when(sms.supportChannel()).thenReturn(ChannelType.MOCK_SMS);
        when(email.supportChannel()).thenReturn(ChannelType.EMAIL);

        ChannelSenderFactory factory = new ChannelSenderFactory(List.of(sms, email));
        assertSame(sms, factory.getSender(ChannelType.MOCK_SMS.getCode()));
        assertSame(email, factory.getSender(ChannelType.EMAIL.getCode()));

        assertThrows(IllegalArgumentException.class, () -> factory.getSender(null));
        assertThrows(IllegalArgumentException.class, () -> factory.getSender(99));
        assertThrows(IllegalArgumentException.class, () -> factory.getSender(ChannelType.WEBHOOK.getCode()));

        // 重复注册同一渠道必须在启动期快速失败抛 IllegalStateException
        ChannelSender dupSms = mock(ChannelSender.class);
        when(dupSms.supportChannel()).thenReturn(ChannelType.MOCK_SMS);
        assertThrows(IllegalStateException.class, () -> new ChannelSenderFactory(List.of(sms, dupSms)));
    }

    @Test
    void testMockSmsChannelSenderDispatchesExpectedRequest() {
        ArgumentCaptor<String> urlCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object> bodyCaptor = ArgumentCaptor.forClass(Object.class);
        RestClient restClient = mockRestClient(urlCaptor, bodyCaptor, "{}");

        MockSmsChannelSender sender = new MockSmsChannelSender(restClient);
        ReflectionTestUtils.setField(sender, "mockSmsBaseUrl", "http://127.0.0.1:8080/mock/sms/send");

        MqMessagePayload payload = MqMessagePayload.builder()
                .bizMsgId("MSG-SMS-1")
                .channelType(ChannelType.MOCK_SMS.getCode())
                .receiver("13912345678")
                .renderedContent("验证码 668899")
                .build();
        sender.send(payload);

        assertEquals("http://127.0.0.1:8080/mock/sms/send", urlCaptor.getValue());
        assertInstanceOf(MockSmsSendReq.class, bodyCaptor.getValue());
        MockSmsSendReq req = (MockSmsSendReq) bodyCaptor.getValue();
        assertEquals("MSG-SMS-1", req.getBizMsgId());
        assertEquals("13912345678", req.getPhone());
        assertEquals("验证码 668899", req.getContent());
    }

    @Test
    void testEmailChannelSenderValidationAndDefaultSubject() {
        JavaMailSender mailSender = mock(JavaMailSender.class);
        EmailChannelSender sender = new EmailChannelSender(mailSender);

        // 1. 未配发件邮箱抛 IllegalStateException
        MqMessagePayload payload = MqMessagePayload.builder()
                .bizMsgId("MSG-MAIL-1")
                .receiver("user@example.com")
                .renderedTitle("")
                .renderedContent("告警详情：CPU 95%")
                .build();
        assertThrows(IllegalStateException.class, () -> sender.send(payload));

        // 2. 配置发件人后，空收件人抛 IllegalArgumentException
        ReflectionTestUtils.setField(sender, "fromAddress", "bot@qq.com");
        MqMessagePayload blankTo = MqMessagePayload.builder().bizMsgId("MSG-MAIL-2").receiver("   ").build();
        assertThrows(IllegalArgumentException.class, () -> sender.send(blankTo));

        // 3. 正常发送且空串标题自动兜底默认主题
        sender.send(payload);
        ArgumentCaptor<SimpleMailMessage> msgCaptor = ArgumentCaptor.forClass(SimpleMailMessage.class);
        verify(mailSender, times(1)).send(msgCaptor.capture());
        SimpleMailMessage sent = msgCaptor.getValue();
        assertEquals("bot@qq.com", sent.getFrom());
        assertArrayEquals(new String[]{"user@example.com"}, sent.getTo());
        assertEquals("PulseMsg 系统通知", sent.getSubject());
        assertEquals("告警详情：CPU 95%", sent.getText());
    }

    @Test
    @SuppressWarnings("unchecked")
    void testWebhookFeishuFormatAndNonZeroBusinessCodeThrows() {
        ArgumentCaptor<String> urlCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object> bodyCaptor = ArgumentCaptor.forClass(Object.class);
        RestClient okClient = mockRestClient(urlCaptor, bodyCaptor, "{\"code\":0,\"msg\":\"success\"}");

        WebhookChannelSender sender = new WebhookChannelSender(okClient, new ObjectMapper());
        MqMessagePayload payload = MqMessagePayload.builder()
                .bizMsgId("MSG-FS-1")
                .receiver("  https://open.feishu.cn/open-apis/bot/v2/hook/test-token  ")
                .renderedTitle("【慢SQL告警】")
                .renderedContent("全表扫描风险")
                .build();
        sender.send(payload);

        assertEquals("https://open.feishu.cn/open-apis/bot/v2/hook/test-token", urlCaptor.getValue());
        Map<String, Object> body = (Map<String, Object>) bodyCaptor.getValue();
        assertEquals("text", body.get("msg_type"));
        assertEquals("【慢SQL告警】\n全表扫描风险", ((Map<String, Object>) body.get("content")).get("text"));

        // 飞书 HTTP 200 但 code != 0 必须抛 IllegalStateException 触发 MQ 重试
        RestClient errClient = mockRestClient(ArgumentCaptor.forClass(String.class), ArgumentCaptor.forClass(Object.class),
                "{\"code\":19024,\"msg\":\"Key Words Not Found\"}");
        WebhookChannelSender errSender = new WebhookChannelSender(errClient, new ObjectMapper());
        assertThrows(IllegalStateException.class, () -> errSender.send(payload));
    }

    @Test
    @SuppressWarnings("unchecked")
    void testWebhookDingTalkFallbackUrlAndNonZeroErrcodeThrows() {
        ArgumentCaptor<String> urlCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object> bodyCaptor = ArgumentCaptor.forClass(Object.class);
        RestClient okClient = mockRestClient(urlCaptor, bodyCaptor, "{\"errcode\":0,\"errmsg\":\"ok\"}");

        WebhookChannelSender sender = new WebhookChannelSender(okClient, new ObjectMapper());
        ReflectionTestUtils.setField(sender, "defaultWebhookUrl", "https://oapi.dingtalk.com/robot/send?access_token=abc");

        // receiver 不是 URL 时回退使用 defaultWebhookUrl；renderedContent 为 null 时也不得抛 NPE
        MqMessagePayload payload = MqMessagePayload.builder()
                .bizMsgId("MSG-DT-1")
                .receiver("ops-alert-group")
                .renderedTitle("")
                .renderedContent(null)
                .build();
        sender.send(payload);

        assertEquals("https://oapi.dingtalk.com/robot/send?access_token=abc", urlCaptor.getValue());
        Map<String, Object> body = (Map<String, Object>) bodyCaptor.getValue();
        assertEquals("text", body.get("msgtype"));
        assertEquals("", ((Map<String, Object>) body.get("text")).get("content"));

        // 钉钉 HTTP 200 但 errcode != 0 必须抛异常
        RestClient errClient = mockRestClient(ArgumentCaptor.forClass(String.class), ArgumentCaptor.forClass(Object.class),
                "{\"errcode\":310000,\"errmsg\":\"keywords not in content\"}");
        WebhookChannelSender errSender = new WebhookChannelSender(errClient, new ObjectMapper());
        ReflectionTestUtils.setField(errSender, "defaultWebhookUrl", "https://oapi.dingtalk.com/robot/send?access_token=abc");
        assertThrows(IllegalStateException.class, () -> errSender.send(payload));

        // 无 URL 且未配默认 URL 抛 IllegalStateException
        WebhookChannelSender unconfigured = new WebhookChannelSender(okClient, new ObjectMapper());
        assertThrows(IllegalStateException.class, () -> unconfigured.send(payload));
    }
}
