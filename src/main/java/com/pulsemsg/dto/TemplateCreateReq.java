package com.pulsemsg.dto;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import lombok.Data;

@Data
@Schema(description = "创建消息模板请求")
public class TemplateCreateReq {

    @NotBlank(message = "templateCode 不能为空")
    @Size(max = 64, message = "templateCode 长度不能超过 64")
    @Pattern(regexp = "^[A-Z0-9_]+$", message = "templateCode 仅允许大写字母、数字和下划线")
    @Schema(description = "业务唯一模板编码", example = "ORDER_PAY_SUCCESS")
    private String templateCode;

    @NotBlank(message = "name 不能为空")
    @Size(max = 128, message = "name 长度不能超过 128")
    @Schema(description = "模板名称", example = "订单支付成功通知")
    private String name;

    @NotNull(message = "channelType 不能为空")
    @Min(value = 1, message = "channelType 取值范围 1~3")
    @Max(value = 3, message = "channelType 取值范围 1~3")
    @Schema(description = "渠道类型：1-Mock短信 2-邮件SMTP 3-Webhook", example = "1")
    private Integer channelType;

    @NotNull(message = "priority 不能为空")
    @Min(value = 1, message = "priority 取值范围 1~2")
    @Max(value = 2, message = "priority 取值范围 1~2")
    @Schema(description = "优先级：1-高优 2-普通", example = "1")
    private Integer priority;

    @Size(max = 256, message = "titleTemplate 长度不能超过 256")
    @Schema(description = "标题模板（邮件/Webhook 使用）", example = "")
    private String titleTemplate = "";

    @NotBlank(message = "contentTemplate 不能为空")
    @Schema(description = "正文模板，支持 ${var} 占位符", example = "【PulseMsg】您的订单 ${orderNo} 已支付成功。")
    private String contentTemplate;

    @Schema(description = "用户频控规则 JSON", example = "{\"windowSec\":60,\"maxCount\":1,\"dailyMax\":10}")
    private String rateLimitRule;
}
