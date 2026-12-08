package com.pulsemsg.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

import java.time.Duration;

/**
 * 下游 HTTP 调用客户端配置（Spring Boot 3.2 RestClient）。
 *
 * <p>显式配置连接超时（2s）与读取超时（3s），防止下游网关假死时无限阻塞业务线程拖垮整机。
 */
@Configuration
public class HttpClientConfig {

    @Bean
    public RestClient restClient() {
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(Duration.ofSeconds(2));
        factory.setReadTimeout(Duration.ofSeconds(3));
        return RestClient.builder()
                .requestFactory(factory)
                .build();
    }
}
