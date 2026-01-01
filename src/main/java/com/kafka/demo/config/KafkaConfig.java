package com.kafka.demo.config;

import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka配置类
 *
 * 负责配置Kafka的基础设施，包括：
 * - KafkaAdmin Bean配置
 * - 主题的自动创建
 * - 分区和副本配置
 *
 * @author Kafka Demo
 */
@Configuration
public class KafkaConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${kafka.default-partitions:3}")
    private int defaultPartitions;

    @Value("${kafka.default-replication-factor:1}")
    private short defaultReplicationFactor;

    /**
     * 配置KafkaAdmin
     * KafkaAdmin用于管理Kafka（创建主题、删除主题等）
     */
    @Bean
    public KafkaAdmin kafkaAdmin() {
        Map<String, Object> configs = new HashMap<>();
        configs.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        return new KafkaAdmin(configs);
    }

    /**
     * 创建demo-topic主题
     * 这是基础示例使用的主题
     */
    @Bean
    public NewTopic demoTopic() {
        return TopicBuilder.name("demo-topic")
                .partitions(defaultPartitions)
                .replicas(defaultReplicationFactor)
                .config("retention.ms", "604800000") // 7天
                .config("compression.type", "snappy")
                .build();
    }

    /**
     * 创建user-topic主题
     * 用于用户相关消息
     */
    @Bean
    public NewTopic userTopic() {
        return TopicBuilder.name("user-topic")
                .partitions(defaultPartitions)
                .replicas(defaultReplicationFactor)
                .config("retention.ms", "604800000")
                .build();
    }

    /**
     * 创建order-topic主题
     * 用于订单相关消息
     */
    @Bean
    public NewTopic orderTopic() {
        return TopicBuilder.name("order-topic")
                .partitions(6) // 订单主题使用更多分区
                .replicas(defaultReplicationFactor)
                .config("retention.ms", "2592000000") // 30天
                .config("compression.type", "gzip")
                .build();
    }

    /**
     * 创建event-topic主题
     * 用于事件消息
     */
    @Bean
    public NewTopic eventTopic() {
        return TopicBuilder.name("event-topic")
                .partitions(defaultPartitions)
                .replicas(defaultReplicationFactor)
                .compact() // 日志压缩策略
                .build();
    }

    /**
     * 创建transaction-topic主题
     * 用于事务消息演示
     */
    @Bean
    public NewTopic transactionTopic() {
        return TopicBuilder.name("transaction-topic")
                .partitions(defaultPartitions)
                .replicas(defaultReplicationFactor)
                .config("min.insync.replicas", "1") // 最小同步副本数
                .build();
    }

    /**
     * 创建stream-input-topic主题
     * Kafka Streams输入主题
     */
    @Bean
    public NewTopic streamInputTopic() {
        return TopicBuilder.name("stream-input-topic")
                .partitions(defaultPartitions)
                .replicas(defaultReplicationFactor)
                .build();
    }

    /**
     * 创建stream-output-topic主题
     * Kafka Streams输出主题
     */
    @Bean
    public NewTopic streamOutputTopic() {
        return TopicBuilder.name("stream-output-topic")
                .partitions(defaultPartitions)
                .replicas(defaultReplicationFactor)
                .build();
    }

    /**
     * 创建message-stats-topic主题
     * 消息统计结果输出主题
     */
    @Bean
    public NewTopic messageStatsTopic() {
        return TopicBuilder.name("message-stats-topic")
                .partitions(defaultPartitions)
                .replicas(defaultReplicationFactor)
                .build();
    }

    /**
     * 创建dead-letter-topic主题
     * 死信队列，用于处理失败的消息
     */
    @Bean
    public NewTopic deadLetterTopic() {
        return TopicBuilder.name("dead-letter-topic")
                .partitions(1)
                .replicas(defaultReplicationFactor)
                .config("retention.ms", "604800000") // 7天
                .build();
    }
}