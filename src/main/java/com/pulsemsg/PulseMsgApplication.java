package com.pulsemsg;

import org.mybatis.spring.annotation.MapperScan;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
@MapperScan("com.pulsemsg.mapper")
public class PulseMsgApplication {

    public static void main(String[] args) {
        SpringApplication.run(PulseMsgApplication.class, args);
    }
}
