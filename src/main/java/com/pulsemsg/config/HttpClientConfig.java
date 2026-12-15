package com.pulsemsg.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

import java.net.http.HttpClient;
import java.time.Duration;

/**
 * 下游 HTTP 调用客户端配置（Spring Boot 3.2 RestClient + JDK 21 原生 HttpClient）。
 *
 * <p>使用 JdkClientHttpRequestFactory 替代旧版 SimpleClientHttpRequestFactory（底层 HttpURLConnection
 * 默认仅缓存 5 个 Keep-Alive 空闲连接，高并发下会反复新建/关闭连接制造海量 TIME_WAIT 耗尽本机临时端口）；
 * 同时显式配置连接超时（2s）与读取超时（3s），防下游假死拖垮业务线程。
 */
@Configuration
public class HttpClientConfig {

    @Bean
    public RestClient restClient() {
        HttpClient httpClient = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(2))
                .build();
        JdkClientHttpRequestFactory factory = new JdkClientHttpRequestFactory(httpClient);
        factory.setReadTimeout(Duration.ofSeconds(3));
        return RestClient.builder()
                .requestFactory(factory)
                .build();
    }
}
