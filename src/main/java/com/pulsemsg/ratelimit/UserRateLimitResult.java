package com.pulsemsg.ratelimit;

import lombok.AllArgsConstructor;
import lombok.Getter;

/**
 * 用户滑动窗口频控 Lua 脚本执行结果枚举。
 *
 * <p>与 user_sliding_window.lua 返回码一一对应，避免业务层硬编码魔法数字。
 */
@Getter
@AllArgsConstructor
public enum UserRateLimitResult {

    ALLOWED(1L, "放行"),
    SHORT_WINDOW_EXCEEDED(0L, "发送过于频繁，已触发短窗口频控限制"),
    DAILY_LIMIT_EXCEEDED(-1L, "今日接收该类消息已达 24 小时上限");

    private final long code;
    private final String defaultMessage;

    /**
     * 将 Lua 脚本返回的 Long 结果映射为强类型枚举（未知结果默认放行以免误伤业务）。
     *
     * @param scriptResult Lua 脚本返回值
     * @return 对应的频控判定结果
     */
    public static UserRateLimitResult fromScriptResult(Long scriptResult) {
        if (scriptResult == null) {
            return ALLOWED;
        }
        for (UserRateLimitResult result : values()) {
            if (result.code == scriptResult) {
                return result;
            }
        }
        return ALLOWED;
    }
}
