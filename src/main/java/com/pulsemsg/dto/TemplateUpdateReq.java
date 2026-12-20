package com.pulsemsg.dto;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.Size;
import lombok.Data;

@Data
@Schema(description = "更新消息模板请求（按 templateCode 局部更新）")
public class TemplateUpdateReq {

    @Size(max = 128, message = "name 长度不能超过 128")
    @Schema(description = "模板名称")
    private String name;

    @Min(value = 1, message = "channelType 取值范围 1~3")
    @Max(value = 3, message = "channelType 取值范围 1~3")
    @Schema(description = "渠道类型：1-Mock短信 2-邮件SMTP 3-Webhook")
    private Integer channelType;

    @Min(value = 1, message = "priority 取值范围 1~2")
    @Max(value = 2, message = "priority 取值范围 1~2")
    @Schema(description = "优先级：1-高优 2-普通")
    private Integer priority;

    @Size(max = 256, message = "titleTemplate 长度不能超过 256")
    @Schema(description = "标题模板")
    private String titleTemplate;

    @Schema(description = "正文模板")
    private String contentTemplate;

    @Schema(description = "用户频控规则 JSON")
    private String rateLimitRule;

    @Min(value = 0, message = "status 只能为 0 或 1")
    @Max(value = 1, message = "status 只能为 0 或 1")
    @Schema(description = "状态：1-启用 0-禁用")
    private Integer status;

    @Min(value = 1, message = "version 最小为 1")
    @Schema(description = "可选期望版本号（传入时校验多端并发编辑乐观锁冲突）", example = "1")
    private Integer version;
}
