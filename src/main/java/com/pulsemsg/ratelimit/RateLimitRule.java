package com.pulsemsg.ratelimit;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 用户维度频控规则模型（对应 msg_template.rate_limit_rule JSON）。
 *
 * <p>示例：{"windowSec":60,"maxCount":1,"dailyMax":10}，表示 60 秒内最多 1 条、24 小时内最多 10 条。
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class RateLimitRule {

    /** 短滑动窗口时长（秒），null 或 <= 0 表示不限制短窗口 */
    private Integer windowSec;

    /** 短滑动窗口内允许的最大发送次数 */
    private Integer maxCount;

    /** 24 小时滚动窗口内允许的最大发送次数，null 或 <= 0 表示不限制日上限 */
    private Integer dailyMax;

    /**
     * 判断当前规则是否至少启用了一项有效频控阈值。
     *
     * @return 启用了短窗口或日上限返回 true，否则返回 false
     */
    public boolean isEffective() {
        boolean hasShortWindow = windowSec != null && windowSec > 0 && maxCount != null && maxCount > 0;
        boolean hasDailyLimit = dailyMax != null && dailyMax > 0;
        return hasShortWindow || hasDailyLimit;
    }
}
