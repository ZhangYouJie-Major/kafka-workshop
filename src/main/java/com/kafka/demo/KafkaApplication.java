package com.kafka.demo;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Kafka Spring Boot 示例应用主类
 *
 * 这是一个完整的Kafka学习示例项目，包含：
 * - 生产者(Producer)示例
 * - 消费者(Consumer)示例
 * - Kafka Streams流处理示例
 * - 管理操作示例
 * - REST API接口
 * - 各种设计模式实现
 *
 * @author Kafka Demo
 * @version 1.0.0
 */
@SpringBootApplication
@EnableKafka                // 启用Kafka
@EnableAsync               // 启用异步处理
@EnableScheduling          // 启用定时任务
public class KafkaApplication {

    public static void main(String[] args) {
        SpringApplication.run(KafkaApplication.class, args);

        System.out.println("===========================================");
        System.out.println("    Kafka Spring Boot Demo 启动成功！");
        System.out.println("    访问地址: http://localhost:8090");
        System.out.println("    API文档: http://localhost:8090/swagger-ui.html");
        System.out.println("    健康检查: http://localhost:8090/actuator/health");
        System.out.println("===========================================");
    }
}