package com.pulsemsg.dto;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Size;
import lombok.Data;

import java.util.List;
import java.util.Map;

@Data
@Schema(description = "批量群发消息请求")
public class MessageBatchSendReq {

    @NotBlank(message = "templateCode 不能为空")
    @Size(max = 64, message = "templateCode 长度不能超过 64")
    @Schema(description = "模板编码", example = "MARKETING_NOTICE")
    private String templateCode;

    @NotEmpty(message = "receivers 不能为空")
    @Size(max = 500, message = "单次批量发送最多支持 500 个接收人")
    @Schema(description = "接收人列表", example = "[\"13900000001\",\"13900000002\"]")
    private List<
            @NotBlank(message = "receiver 不能为空")
            @Size(max = 128, message = "receiver 长度不能超过 128")
            String> receivers;

    @Schema(description = "模板占位符公共参数", example = "{\"user\":\"测试用户\",\"detail\":\"满100减20\"}")
    private Map<String, String> params;

    @Size(max = 64, message = "createdBy 长度不能超过 64")
    @Schema(description = "调用方标识", example = "marketing-service")
    private String createdBy;
}
