package com.pulsemsg.channel;

import com.pulsemsg.common.enums.ChannelType;
import com.pulsemsg.mq.MqMessagePayload;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

/**
 * 真实邮件渠道发送器（基于 Spring Mail + QQ/163 SMTP SSL，密钥通过环境变量注入）。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class EmailChannelSender implements ChannelSender {

    private final JavaMailSender mailSender;

    @Value("${spring.mail.username:}")
    private String fromAddress;

    @Override
    public ChannelType supportChannel() {
        return ChannelType.EMAIL;
    }

    /**
     * 通过 SMTP 向真实邮箱发送通知邮件。
     *
     * <p>主要处理流程：
     * 1. 校验 fromAddress 非空白（否则抛 IllegalStateException 提示通过环境变量 MAIL_USERNAME / MAIL_PASSWORD 配置）；
     * 2. 校验 payload.getReceiver() 非空白；
     * 3. 构造 SimpleMailMessage：设置 from、to、subject（renderedTitle 非空白用之，否则默认 "PulseMsg 系统通知"）、text（renderedContent）；
     * 4. 调用 mailSender.send(message) 发出真实邮件，并记录 info 日志（脱敏或只打 bizMsgId + receiver）。
     *
     * @param payload MQ 消息载荷
     */
    @Override
    public void send(MqMessagePayload payload) {
        if(!StringUtils.hasText(fromAddress)) throw new IllegalStateException("fromAddress为空白，请通过环境变量 MAIL_USERNAME / MAIL_PASSWORD 配置");
        if (!StringUtils.hasText(payload.getReceiver())) throw new IllegalArgumentException("收件人邮箱不能为空");
        SimpleMailMessage message = new SimpleMailMessage();
        message.setFrom(fromAddress);
        message.setTo(payload.getReceiver());
        message.setSubject(!StringUtils.hasText(payload.getRenderedTitle()) ? "PulseMsg 系统通知" : payload.getRenderedTitle());
        message.setText(payload.getRenderedContent() == null ? "" : payload.getRenderedContent());
        mailSender.send(message);
        log.info("邮件发送成功, bizMsgId={}, to={}", payload.getBizMsgId(), payload.getReceiver());
    }
}
