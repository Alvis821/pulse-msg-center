package com.pulsemsg.common.enums;

import lombok.AllArgsConstructor;
import lombok.Getter;

@Getter
@AllArgsConstructor
public enum RecordStatus {

    INIT(0, "待发送"),
    SUCCESS(1, "发送成功"),
    FAILED(2, "最终失败"),
    BLOCKED(3, "频控/黑名单拦截");

    private final int code;
    private final String desc;
}
