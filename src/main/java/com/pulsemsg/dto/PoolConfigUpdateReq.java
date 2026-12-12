package com.pulsemsg.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import lombok.Data;

/**
 * 线程池运行期动态调参请求体（支持局部更新，未传字段保持原值）。
 */
@Data
public class PoolConfigUpdateReq {

    @Min(value = 1, message = "corePoolSize 最小为 1")
    @Max(value = 256, message = "corePoolSize 最大为 256")
    private Integer corePoolSize;

    @Min(value = 1, message = "maxPoolSize 最小为 1")
    @Max(value = 256, message = "maxPoolSize 最大为 256")
    private Integer maxPoolSize;

    @Min(value = 1, message = "keepAliveSeconds 最小为 1 秒")
    @Max(value = 3600, message = "keepAliveSeconds 最大为 3600 秒")
    private Long keepAliveSeconds;
}
