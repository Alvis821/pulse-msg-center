package com.pulsemsg.channel;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.pulsemsg.common.enums.ChannelType;
import com.pulsemsg.mq.MqMessagePayload;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.web.client.RestClient;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 钉钉 / 飞书群机器人 Webhook 真实触达发送器（按 URL 自动适配 JSON 报文格式）。
 *
 * <p>同时作为后续副项目 ops-pilot-agent 联动告警的真实出口。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class WebhookChannelSender implements ChannelSender {

    private final RestClient restClient;
    private final ObjectMapper objectMapper;

    @Value("${pulse.webhook.default-url:}")
    private String defaultWebhookUrl;

    @Override
    public ChannelType supportChannel() {
        return ChannelType.WEBHOOK;
    }

    /**
     * 发送钉钉或飞书群机器人文本告警，并校验平台业务错误码。
     *
     * <p>主要处理流程：
     * 1. 解析目标 URL：若 payload.getReceiver() 以 "http://" 或 "https://" 开头则直接用它，否则回退使用 defaultWebhookUrl；
     *    若最终仍为空白，抛 IllegalStateException("未配置 Webhook URL，请通过 receiver 或环境变量 PULSE_WEBHOOK_URL 传入")；
     * 2. 拼接完整消息正文 text：若 renderedTitle 非空白则拼接 renderedTitle + "\n" + renderedContent，否则直接用 renderedContent；
     * 3. 按平台 URL 构造 JSON 报文 Map：
     *    a. 飞书（URL 含 "feishu.cn" 或 "larksuite.com"）：{"msg_type": "text", "content": {"text": text}}；
     *    b. 钉钉（默认）：{"msgtype": "text", "text": {"content": text}}；
     * 4. 通过 restClient.post().uri(targetUrl).contentType(MediaType.APPLICATION_JSON).body(body).retrieve().body(String.class) 发送；
     * 5. 校验响应体业务码（钉钉返回 errcode != 0 或飞书返回 code != 0 时虽 HTTP 200 仍属于发送失败！），
     *    命中非 0 业务码则抛 IllegalStateException 触发 RocketMQ 重试。
     *
     * @param payload MQ 消息载荷
     */
    @Override
    public void send(MqMessagePayload payload) {
        String receiver = payload.getReceiver() == null ? null : payload.getReceiver().trim();
        String targetUrl;
        if (StringUtils.hasText(receiver)
                && (receiver.startsWith("http://") || receiver.startsWith("https://"))) {
            targetUrl = receiver;
        } else {
            targetUrl = defaultWebhookUrl == null ? null : defaultWebhookUrl.trim();
        }
        if (!StringUtils.hasText(targetUrl)) {
            throw new IllegalStateException("未配置 Webhook URL，请通过 receiver 或环境变量 PULSE_WEBHOOK_URL 传入");
        }

        String renderedTitle = payload.getRenderedTitle();
        String renderedContent = payload.getRenderedContent() == null ? "" : payload.getRenderedContent();
        String text = StringUtils.hasText(renderedTitle)
                ? renderedTitle + "\n" + renderedContent
                : renderedContent;

        Map<String, Object> body = new LinkedHashMap<>();
        boolean isFeishu = targetUrl.contains("feishu.cn") || targetUrl.contains("larksuite.com");
        if (isFeishu) {
            body.put("msg_type", "text");
            body.put("content", Map.of("text", text));
        } else {
            body.put("msgtype", "text");
            body.put("text", Map.of("content", text));
        }

        String response = restClient.post()
                .uri(targetUrl)
                .contentType(MediaType.APPLICATION_JSON)
                .body(body)
                .retrieve()
                .body(String.class);

        if (!StringUtils.hasText(response)) {
            log.info("Webhook 告警发送成功, bizMsgId={}, platform={}", payload.getBizMsgId(), isFeishu ? "FEISHU" : "DINGTALK");
            return;
        }
        try {
            JsonNode root = objectMapper.readTree(response);
            if (isFeishu) {
                int code = root.path("code").asInt(0);
                if (code != 0) throw new IllegalStateException("飞书 Webhook 发送失败: " + response);
            } else {
                int errcode = root.path("errcode").asInt(0);
                if (errcode != 0) throw new IllegalStateException("钉钉 Webhook 发送失败: " + response);
            }
            log.info("Webhook 告警发送成功, bizMsgId={}, platform={}", payload.getBizMsgId(), isFeishu ? "FEISHU" : "DINGTALK");
        } catch (IllegalStateException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException("解析 Webhook 响应失败: " + response, e);
        }
    }
}
