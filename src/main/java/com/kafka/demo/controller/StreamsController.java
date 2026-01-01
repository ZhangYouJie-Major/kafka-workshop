package com.kafka.demo.controller;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka Streams控制器
 *
 * 提供Kafka Streams相关的REST API：
 * - 查询流处理状态
 * - 查询状态存储
 * - 发送测试数据
 * - 获取统计信息
 *
 * @author Kafka Demo
 */
@RestController
@RequestMapping("/api/streams")
@Tag(name = "Kafka Streams", description = "Kafka Streams流处理API")
public class StreamsController {

    private static final Logger logger = LoggerFactory.getLogger(StreamsController.class);

    @Autowired
    private StreamsBuilderFactoryBean streamsBuilderFactoryBean;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    /**
     * 获取Kafka Streams状态
     */
    @GetMapping("/status")
    @Operation(summary = "获取Streams状态", description = "获取当前Kafka Streams应用的运行状态")
    public Map<String, Object> getStreamsStatus() {
        Map<String, Object> status = new HashMap<>();

        try {
            KafkaStreams kafkaStreams = streamsBuilderFactoryBean.getKafkaStreams();
            if (kafkaStreams != null) {
                status.put("state", kafkaStreams.state().toString());
                status.put("isRunning", kafkaStreams.state().isRunningOrRebalancing());
                status.put("metrics", kafkaStreams.metrics().size());
            } else {
                status.put("state", "NOT_INITIALIZED");
                status.put("isRunning", false);
            }
        } catch (Exception e) {
            logger.error("获取Streams状态失败", e);
            status.put("error", e.getMessage());
        }

        return status;
    }

    /**
     * 查询WordCount统计结果
     */
    @GetMapping("/wordcount")
    @Operation(summary = "查询单词统计", description = "查询WordCount流处理的统计结果")
    public Map<String, Long> getWordCounts(
            @Parameter(description = "限制返回结果数量，默认100")
            @RequestParam(defaultValue = "100") int limit) {

        Map<String, Long> wordCounts = new HashMap<>();

        try {
            KafkaStreams kafkaStreams = streamsBuilderFactoryBean.getKafkaStreams();
            if (kafkaStreams == null) {
                logger.warn("KafkaStreams未初始化");
                return wordCounts;
            }

            // 查询状态存储
            ReadOnlyKeyValueStore<String, Long> store = kafkaStreams.store(
                    StoreQueryParameters.fromNameAndType(
                            "word-counts-store",
                            QueryableStoreTypes.keyValueStore()
                    )
            );

            // 获取所有单词计数
            int count = 0;
            KeyValueIterator<String, Long> iterator = store.all();
            while (iterator.hasNext() && count < limit) {
                KeyValue<String, Long> entry = iterator.next();
                wordCounts.put(entry.key, entry.value);
                count++;
            }
            iterator.close();

            logger.info("查询到 {} 个单词统计结果", wordCounts.size());

        } catch (Exception e) {
            logger.error("查询WordCount失败", e);
        }

        return wordCounts;
    }

    /**
     * 查询特定单词的统计
     */
    @GetMapping("/wordcount/{word}")
    @Operation(summary = "查询单个单词统计", description = "查询指定单词的出现次数")
    public Map<String, Object> getWordCount(
            @Parameter(description = "要查询的单词")
            @PathVariable String word) {

        Map<String, Object> result = new HashMap<>();
        result.put("word", word);

        try {
            KafkaStreams kafkaStreams = streamsBuilderFactoryBean.getKafkaStreams();
            if (kafkaStreams == null) {
                result.put("count", 0);
                result.put("message", "KafkaStreams未初始化");
                return result;
            }

            ReadOnlyKeyValueStore<String, Long> store = kafkaStreams.store(
                    StoreQueryParameters.fromNameAndType(
                            "word-counts-store",
                            QueryableStoreTypes.keyValueStore()
                    )
            );

            Long count = store.get(word.toLowerCase());
            result.put("count", count != null ? count : 0);
            result.put("message", count != null ? "找到统计数据" : "未找到该单词");

        } catch (Exception e) {
            logger.error("查询单词 '{}' 失败", word, e);
            result.put("count", 0);
            result.put("error", e.getMessage());
        }

        return result;
    }

    /**
     * 查询消息类型统计
     */
    @GetMapping("/message-stats/types")
    @Operation(summary = "查询消息类型统计", description = "查询各消息类型的数量统计")
    public Map<String, Long> getMessageTypeStats() {
        Map<String, Long> stats = new HashMap<>();

        try {
            KafkaStreams kafkaStreams = streamsBuilderFactoryBean.getKafkaStreams();
            if (kafkaStreams == null) {
                logger.warn("KafkaStreams未初始化");
                return stats;
            }

            ReadOnlyKeyValueStore<String, Long> store = kafkaStreams.store(
                    StoreQueryParameters.fromNameAndType(
                            "message-type-counts",
                            QueryableStoreTypes.keyValueStore()
                    )
            );

            KeyValueIterator<String, Long> iterator = store.all();
            while (iterator.hasNext()) {
                KeyValue<String, Long> entry = iterator.next();
                stats.put(entry.key, entry.value);
            }
            iterator.close();

            logger.info("查询到 {} 种消息类型统计", stats.size());

        } catch (Exception e) {
            logger.error("查询消息类型统计失败", e);
        }

        return stats;
    }

    /**
     * 发送测试文本到stream-input-topic
     */
    @PostMapping("/test/wordcount")
    @Operation(summary = "发送WordCount测试数据", description = "发送测试文本到stream-input-topic进行词频统计")
    public Map<String, Object> sendTestText(
            @Parameter(description = "测试文本内容")
            @RequestParam String text) {

        Map<String, Object> result = new HashMap<>();

        try {
            kafkaTemplate.send("stream-input-topic", text);
            result.put("success", true);
            result.put("message", "测试文本已发送");
            result.put("text", text);
            result.put("wordCount", text.split("\\s+").length);

            logger.info("发送测试文本到stream-input-topic: {}", text);

        } catch (Exception e) {
            logger.error("发送测试文本失败", e);
            result.put("success", false);
            result.put("error", e.getMessage());
        }

        return result;
    }

    /**
     * 获取Streams指标信息
     */
    @GetMapping("/metrics")
    @Operation(summary = "获取Streams指标", description = "获取Kafka Streams的性能指标")
    public Map<String, Object> getMetrics() {
        Map<String, Object> metrics = new HashMap<>();

        try {
            KafkaStreams kafkaStreams = streamsBuilderFactoryBean.getKafkaStreams();
            if (kafkaStreams != null) {
                Map<MetricName, ? extends Metric> kafkaMetrics = kafkaStreams.metrics();
                metrics.put("totalMetrics", kafkaMetrics.size());
                metrics.put("state", kafkaStreams.state().toString());

                // 提取一些关键指标
                for (Map.Entry<MetricName, ? extends Metric> entry : kafkaMetrics.entrySet()) {
                    String name = entry.getKey().name();
                    if (name.contains("records-consumed") ||
                        name.contains("records-processed") ||
                        name.contains("commit-latency")) {
                        metrics.put(name, entry.getValue().metricValue());
                    }
                }
            }
        } catch (Exception e) {
            logger.error("获取Streams指标失败", e);
            metrics.put("error", e.getMessage());
        }

        return metrics;
    }
}
