package com.kafka.demo.streaming;

import com.kafka.demo.model.Message;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.support.serializer.JsonSerde;

import java.time.Duration;

/**
 * 实时消息统计流处理器
 *
 * 演示更实用的流处理场景：
 * - 读取Message对象
 * - 按消息类型统计
 * - 窗口聚合（时间窗口）
 * - 过滤和转换
 *
 * 主题配置：
 * - 输入：demo-topic（Message对象）
 * - 输出：message-stats-topic（统计结果）
 *
 * @author Kafka Demo
 */
@Configuration
public class MessageStatsStreamProcessor {

    private static final Logger logger = LoggerFactory.getLogger(MessageStatsStreamProcessor.class);

    /**
     * 构建消息统计流处理拓扑
     *
     * 处理流程：
     * 1. 从demo-topic读取Message对象
     * 2. 过滤有效消息
     * 3. 按消息类型分组统计
     * 4. 使用时间窗口进行聚合
     * 5. 输出统计结果
     *
     * @param streamsBuilder StreamsBuilder实例
     * @return KStream拓扑
     */
    @Bean
    public KStream<String, Message> messageStatsStream(StreamsBuilder streamsBuilder) {
        // 配置Message的JSON序列化/反序列化
        JsonSerde<Message> messageSerde = new JsonSerde<>(Message.class);
        messageSerde.ignoreTypeHeaders();

        // 1. 从demo-topic创建KStream
        KStream<String, Message> messageStream = streamsBuilder
                .stream("demo-topic",
                        Consumed.with(Serdes.String(), messageSerde));

        // 2. 过滤掉空消息
        KStream<String, Message> validMessages = messageStream
                .filterNot((key, message) -> message == null || message.getContent() == null)
                .peek((key, message) ->
                        logger.info("处理消息 - ID: {}, 类型: {}, 内容长度: {}",
                                message.getId(),
                                message.getType(),
                                message.getContent().length())
                );

        // 3. 按消息类型统计（简单计数）
        validMessages
                .groupBy((key, message) ->
                                message.getType() != null ? message.getType().toString() : "UNKNOWN",
                        Grouped.with(Serdes.String(), messageSerde))
                .count(Materialized.as("message-type-counts"))
                .toStream()
                .peek((type, count) ->
                        logger.info("消息类型统计 - 类型: {}, 总数: {}", type, count)
                );

        // 4. 按消息类型的时间窗口统计（5分钟窗口）
        TimeWindowedKStream<String, Message> windowedStream = validMessages
                .groupBy((key, message) ->
                                message.getType() != null ? message.getType().toString() : "UNKNOWN",
                        Grouped.with(Serdes.String(), messageSerde))
                .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(5)));

        // 窗口内统计
        windowedStream
                .count(Materialized.as("windowed-message-counts"))
                .toStream()
                .map((windowedKey, count) -> {
                    String type = windowedKey.key();
                    long start = windowedKey.window().start();
                    long end = windowedKey.window().end();
                    String result = String.format("窗口统计[%s] 类型:%s, 数量:%d, 时间窗口:[%d-%d]",
                            type, type, count, start, end);
                    logger.info(result);
                    return KeyValue.pair(type, result);
                })
                .to("message-stats-topic", Produced.with(Serdes.String(), Serdes.String()));

        // 5. 按发送者统计消息数量
        validMessages
                .filter((key, message) -> message.getSender() != null && !message.getSender().isEmpty())
                .groupBy((key, message) -> message.getSender(),
                        Grouped.with(Serdes.String(), messageSerde))
                .count(Materialized.as("sender-message-counts"))
                .toStream()
                .peek((sender, count) ->
                        logger.info("发送者统计 - 发送者: {}, 消息数: {}", sender, count)
                );

        // 6. 内容长度分析
        validMessages
                .mapValues(message -> {
                    int length = message.getContent().length();
                    if (length < 50) return "SHORT";
                    else if (length < 200) return "MEDIUM";
                    else return "LONG";
                })
                .groupBy((key, category) -> category, Grouped.with(Serdes.String(), Serdes.String()))
                .count(Materialized.as("message-length-distribution"))
                .toStream()
                .peek((category, count) ->
                        logger.info("消息长度分布 - 类别: {}, 数量: {}", category, count)
                );

        return validMessages;
    }

    /**
     * 添加message-stats-topic主题配置到KafkaConfig
     * 注意：需要在KafkaConfig.java中添加此主题的Bean定义
     */
}
