package com.chat.service;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * 启动类：扫描 com.chat 下 common/dao/service 的组件；
 * Mapper 由 MysqlMybatisConfig / RagMybatisConfig 的 @MapperScan 分别绑定两个数据源。
 * @EnableScheduling 用于 RagCleanupTask 定时清理僵尸 INGESTING 版本与过期幂等键。
 */
@SpringBootApplication(scanBasePackages = "com.chat")
@EnableScheduling
public class ChatServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(ChatServiceApplication.class, args);
    }
}
