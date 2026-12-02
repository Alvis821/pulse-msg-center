package com.pulsemsg.dto;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import lombok.Data;

@Data
@Schema(description = "Mock 短信网关故障与延迟注入配置")
public class MockSmsConfigReq {

    @Min(value = 0, message = "delayMs 不能小于 0")
    @Max(value = 10000, message = "delayMs 不能大于 10000")
    @Schema(description = "固定模拟网络耗时（毫秒）", example = "50")
    private Long delayMs;

    @DecimalMin(value = "0.0", message = "failRate 必须在 0.0 ~ 1.0 之间")
    @DecimalMax(value = "1.0", message = "failRate 必须在 0.0 ~ 1.0 之间")
    @Schema(description = "随机失败率（0.0 ~ 1.0）", example = "0.0")
    private Double failRate;
}
