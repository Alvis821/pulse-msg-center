package com.pulsemsg.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class OpenApiConfig {

    @Bean
    public OpenAPI pulseMsgOpenAPI() {
        return new OpenAPI()
                .info(new Info()
                        .title("PulseMsg 企业级多渠道消息触达中台 API")
                        .description("高并发多渠道消息触达中台：多级缓存 / 责任链频控 / Outbox 事务 / RocketMQ 优先级隔离与死信补偿 / JUC 隔离线程池")
                        .version("v0.1.0"));
    }
}
