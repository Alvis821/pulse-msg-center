package com.pulsemsg.dto;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotBlank;
import lombok.Data;

@Data
@Schema(description = "Mock 短信发送请求")
public class MockSmsSendReq {

    @NotBlank(message = "bizMsgId 不能为空")
    @Schema(description = "业务唯一消息ID", example = "MSG_TEST_001")
    private String bizMsgId;

    @NotBlank(message = "phone 不能为空")
    @Schema(description = "目标手机号", example = "13800138000")
    private String phone;

    @NotBlank(message = "content 不能为空")
    @Schema(description = "短信正文", example = "【PulseMsg】您的验证码为 123456")
    private String content;
}
