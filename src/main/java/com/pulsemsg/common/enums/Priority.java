package com.pulsemsg.common.enums;

import lombok.AllArgsConstructor;
import lombok.Getter;

@Getter
@AllArgsConstructor
public enum Priority {

    HIGH(1, "高优实时通道"),
    NORMAL(2, "普通批量通道");

    private final int code;
    private final String desc;

    public static Priority fromCode(int code) {
        for (Priority p : values()) {
            if (p.code == code) {
                return p;
            }
        }
        return NORMAL;
    }
}
