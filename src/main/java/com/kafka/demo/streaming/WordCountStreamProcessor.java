package com.kafka.demo.streaming;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.support.serializer.JsonSerde;

import java.util.Arrays;

/**
 * WordCount流处理示例
 *
 * 这是Kafka Streams的经典示例，演示了：
 * - 从输入主题读取文本消息
 * - 将文本分割成单词
 * - 统计每个单词的出现次数
 * - 将结果写入输出主题
 *
 * 流处理拓扑：
 * stream-input-topic -> flatMap(分词) -> groupBy(单词) -> count -> to(stream-output-topic)
 *
 * @author Kafka Demo
 */
@Configuration
public class WordCountStreamProcessor {

    private static final Logger logger = LoggerFactory.getLogger(WordCountStreamProcessor.class);

    /**
     * 构建WordCount流处理拓扑
     *
     * 处理流程：
     * 1. 从stream-input-topic读取消息
     * 2. 转换为小写并按空格分词
     * 3. 按单词分组并计数
     * 4. 将结果发送到stream-output-topic
     *
     * @param streamsBuilder StreamsBuilder实例
     * @return KStream拓扑
     */
    @Bean
    public KStream<String, String> wordCountStream(StreamsBuilder streamsBuilder) {
        // 1. 从输入主题创建KStream
        KStream<String, String> inputStream = streamsBuilder
                .stream("stream-input-topic", Consumed.with(Serdes.String(), Serdes.String()));

        // 2. 打印输入消息（用于调试）
        inputStream.peek((key, value) ->
                logger.info("收到消息 - Key: {}, Value: {}", key, value)
        );

        // 3. 分词、分组、计数
        KTable<String, Long> wordCounts = inputStream
                // 将消息值转换为小写，避免大小写差异
                .mapValues(value -> value.toLowerCase())
                // 将每行文本分割成单词
                .flatMapValues(value -> Arrays.asList(value.split("\\s+")))
                // 过滤掉空字符串
                .filterNot((key, word) -> word.isEmpty())
                // 按单词重新分组（key变为单词）
                .groupBy((key, word) -> word, Grouped.with(Serdes.String(), Serdes.String()))
                // 计数
                .count(Materialized.as("word-counts-store"));

        // 4. 将KTable转换为KStream并输出
        KStream<String, Long> outputStream = wordCounts.toStream();

        // 5. 打印输出结果
        outputStream.peek((word, count) ->
                logger.info("单词统计 - 单词: {}, 次数: {}", word, count)
        );

        // 6. 将结果发送到输出主题（需要将Long转换为String）
        outputStream
                .mapValues(count -> String.valueOf(count))
                .to("stream-output-topic", Produced.with(Serdes.String(), Serdes.String()));

        return inputStream;
    }
}
