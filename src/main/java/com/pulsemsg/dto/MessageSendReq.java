package com.pulsemsg.dto;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import lombok.Data;

import java.util.Map;

@Data
@Schema(description = "单条消息发送请求")
public class MessageSendReq {

    @NotBlank(message = "templateCode 不能为空")
    @Size(max = 64, message = "templateCode 长度不能超过 64")
    @Schema(description = "模板编码", example = "AUTH_LOGIN_CODE")
    private String templateCode;

    @NotBlank(message = "receiver 不能为空")
    @Size(max = 128, message = "receiver 长度不能超过 128")
    @Schema(description = "目标接收人（手机号/邮箱/Webhook标识）", example = "13912345678")
    private String receiver;

    @Schema(description = "模板占位符参数", example = "{\"code\":\"123456\"}")
    private Map<String, String> params;

    @Size(max = 64, message = "bizMsgId 长度不能超过 64")
    @Schema(description = "可选业务唯一消息ID（不传由服务端自动生成，用于防重幂等）")
    private String bizMsgId;

    @Size(max = 64, message = "createdBy 长度不能超过 64")
    @Schema(description = "调用方标识", example = "order-service")
    private String createdBy;
}
