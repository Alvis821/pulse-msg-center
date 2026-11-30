package com.pulsemsg.common.enums;

import lombok.AllArgsConstructor;
import lombok.Getter;

@Getter
@AllArgsConstructor
public enum ChannelType {

    MOCK_SMS(1, "SMS", "Mock短信网关"),
    EMAIL(2, "EMAIL", "真实邮件(SMTP)"),
    WEBHOOK(3, "WEBHOOK", "钉钉/飞书Webhook");

    private final int code;
    private final String tag;
    private final String desc;

    public static ChannelType fromCode(int code) {
        for (ChannelType type : values()) {
            if (type.code == code) {
                return type;
            }
        }
        throw new IllegalArgumentException("Unsupported channelType code: " + code);
    }
}
