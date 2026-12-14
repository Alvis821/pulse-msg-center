package com.pulsemsg.channel;

import com.pulsemsg.common.enums.ChannelType;
import com.pulsemsg.dto.MockSmsSendReq;
import com.pulsemsg.mq.MqMessagePayload;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

/**
 * Mock 短信压测渠道发送器（承载 V2 压测、故障注入与重试/死信演练）。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class MockSmsChannelSender implements ChannelSender {

    private final RestClient restClient;

    @Value("${pulse.mock-sms.base-url:http://127.0.0.1:8080/mock/sms/send}")
    private String mockSmsBaseUrl;

    @Override
    public ChannelType supportChannel() {
        return ChannelType.MOCK_SMS;
    }

    /**
     * 通过 RestClient 调用本地 MockSmsController 模拟发短信。
     *
     * <p>主要处理流程：
     * 1. 构造 MockSmsSendReq（bizMsgId、phone=payload.getReceiver()、content=payload.getRenderedContent()）；
     * 2. 使用 restClient.post().uri(mockSmsBaseUrl).contentType(MediaType.APPLICATION_JSON).body(req).retrieve().toBodilessEntity() 发起调用；
     * 3. 下游返回 503 或超时时 RestClient 自动抛异常，上层消费调度器会自动触发 RocketMQ 重试。
     *
     * @param payload MQ 消息载荷
     */
    @Override
    public void send(MqMessagePayload payload) {
        MockSmsSendReq req = new MockSmsSendReq();
        req.setBizMsgId(payload.getBizMsgId());
        req.setPhone(payload.getReceiver());
        req.setContent(payload.getRenderedContent());
        restClient.post().uri(mockSmsBaseUrl).contentType(MediaType.APPLICATION_JSON).body(req).retrieve().toBodilessEntity();
    }
}
