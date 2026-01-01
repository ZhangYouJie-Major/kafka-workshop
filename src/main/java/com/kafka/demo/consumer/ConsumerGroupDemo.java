package com.kafka.demo.consumer;

import com.kafka.demo.model.Message;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.ConsumerSeekAware;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 消费者组示例
 *
 * 演示消费者组的负载均衡和再平衡
 * 同一个消费者组中的多个消费者会自动分配分区
 *
 * @author Kafka Demo
 */
@Slf4j
@Component
public class ConsumerGroupDemo implements ConsumerSeekAware {

    // 记录每个消费者处理的分区
    private final Map<Integer, String> partitionAssignment = new ConcurrentHashMap<>();

    /**
     * 消费者1 - 属于consumer-group-demo组
     * 会自动分配部分分区
     */
    @KafkaListener(
        id = "consumer-1",
        topics = "group-demo-topic",
        groupId = "consumer-group-demo",
        concurrency = "1"
    )
    public void consumer1(ConsumerRecord<String, Message> record,
                         @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                         @Header(KafkaHeaders.GROUP_ID) String groupId,
                         Acknowledgment ack) {
        log.info("消费者1 - GroupId: {}, Partition: {}, Offset: {}, Message: {}",
            groupId, partition, record.offset(), record.value());

        partitionAssignment.put(partition, "consumer-1");

        // 处理消息
        processMessage("consumer-1", record.value());

        // 确认消息
        ack.acknowledge();
    }

    /**
     * 消费者2 - 属于consumer-group-demo组
     * 会自动分配部分分区
     */
    @KafkaListener(
        id = "consumer-2",
        topics = "group-demo-topic",
        groupId = "consumer-group-demo",
        concurrency = "1"
    )
    public void consumer2(ConsumerRecord<String, Message> record,
                         @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                         @Header(KafkaHeaders.GROUP_ID) String groupId,
                         Acknowledgment ack) {
        log.info("消费者2 - GroupId: {}, Partition: {}, Offset: {}, Message: {}",
            groupId, partition, record.offset(), record.value());

        partitionAssignment.put(partition, "consumer-2");

        // 处理消息
        processMessage("consumer-2", record.value());

        // 确认消息
        ack.acknowledge();
    }

    /**
     * 消费者3 - 属于consumer-group-demo组
     * 会自动分配部分分区
     */
    @KafkaListener(
        id = "consumer-3",
        topics = "group-demo-topic",
        groupId = "consumer-group-demo",
        concurrency = "1"
    )
    public void consumer3(ConsumerRecord<String, Message> record,
                         @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                         @Header(KafkaHeaders.GROUP_ID) String groupId,
                         Acknowledgment ack) {
        log.info("消费者3 - GroupId: {}, Partition: {}, Offset: {}, Message: {}",
            groupId, partition, record.offset(), record.value());

        partitionAssignment.put(partition, "consumer-3");

        // 处理消息
        processMessage("consumer-3", record.value());

        // 确认消息
        ack.acknowledge();
    }

    /**
     * 独立消费者 - 属于不同的消费者组
     * 会接收到所有消息（不同组可以消费同一条消息）
     */
    @KafkaListener(
        id = "independent-consumer",
        topics = "group-demo-topic",
        groupId = "independent-consumer-group"
    )
    public void independentConsumer(ConsumerRecord<String, Message> record,
                                   @Header(KafkaHeaders.GROUP_ID) String groupId) {
        log.info("独立消费者 - GroupId: {}, Partition: {}, Offset: {}, Message: {}",
            groupId, record.partition(), record.offset(), record.value());

        // 独立处理消息
        processMessage("independent", record.value());
    }

    /**
     * 实现ConsumerSeekAware接口
     * 监听分区分配和再平衡事件
     */
    @Override
    public void onPartitionsAssigned(Map<TopicPartition, Long> assignments,
                                    ConsumerSeekAware.ConsumerSeekCallback callback) {
        log.info("=== 分区分配事件 ===");
        assignments.forEach((topicPartition, offset) -> {
            log.info("分配分区 - Topic: {}, Partition: {}, Offset: {}",
                topicPartition.topic(), topicPartition.partition(), offset);
        });
    }

    @Override
    public void onPartitionsRevoked(java.util.Collection<TopicPartition> partitions) {
        log.info("=== 分区撤销事件（再平衡开始） ===");
        partitions.forEach(topicPartition -> {
            log.info("撤销分区 - Topic: {}, Partition: {}",
                topicPartition.topic(), topicPartition.partition());
        });
    }

    @Override
    public void onIdleContainer(Map<TopicPartition, Long> assignments,
                               ConsumerSeekAware.ConsumerSeekCallback callback) {
        log.debug("容器空闲");
    }

    /**
     * 处理消息的业务逻辑
     */
    private void processMessage(String consumerId, Message message) {
        log.debug("{} 正在处理消息: {}", consumerId, message.getId());

        // 模拟处理耗时
        try {
            Thread.sleep(100);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        log.debug("{} 消息处理完成", consumerId);
    }

    /**
     * 获取分区分配情况
     */
    public Map<Integer, String> getPartitionAssignment() {
        return partitionAssignment;
    }

    /**
     * 打印分区分配报告
     */
    public void printAssignmentReport() {
        log.info("===== 分区分配报告 =====");
        partitionAssignment.forEach((partition, consumer) -> {
            log.info("分区 {} 分配给 {}", partition, consumer);
        });
        log.info("=======================");
    }
}