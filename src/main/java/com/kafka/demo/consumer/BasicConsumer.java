package com.kafka.demo.consumer;

import com.kafka.demo.model.Message;
import com.kafka.demo.model.Order;
import com.kafka.demo.model.User;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 基础消费者示例
 *
 * 演示各种消费消息的方式
 *
 * @author Kafka Demo
 */
@Slf4j
@Component
public class BasicConsumer {

    // 消息计数器
    private final AtomicInteger messageCounter = new AtomicInteger(0);

    // 消息存储（用于演示）
    private final ConcurrentHashMap<String, Message> messageStore = new ConcurrentHashMap<>();

    /**
     * 自动提交偏移量的消费者
     * 最简单的消费方式
     */
    @KafkaListener(topics = "demo-topic", groupId = "demo-group-auto")
    public void consumeWithAutoCommit(String message) {
        int count = messageCounter.incrementAndGet();
        log.info("自动提交消费者 - 收到消息 #{}: {}", count, message);

        // 处理消息业务逻辑
        processMessage(message);
    }

    /**
     * 手动提交偏移量的消费者
     * 提供更精确的偏移量控制
     */
    @KafkaListener(
        topics = "demo-topic",
        groupId = "demo-group-manual",
        containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeWithManualCommit(ConsumerRecord<String, Message> record, Acknowledgment ack) {
        try {
            log.info("手动提交消费者 - Topic: {}, Partition: {}, Offset: {}, Key: {}, Value: {}",
                record.topic(),
                record.partition(),
                record.offset(),
                record.key(),
                record.value());

            // 处理消息
            Message message = record.value();
            messageStore.put(message.getId(), message);

            // 手动确认（提交偏移量）
            ack.acknowledge();
            log.info("消息处理成功，偏移量已提交");

        } catch (Exception e) {
            log.error("消息处理失败，不提交偏移量", e);
            // 不调用 ack.acknowledge()，消息将被重新消费
        }
    }

    /**
     * 消费Message对象
     * 自动反序列化为Java对象
     */
    @KafkaListener(topics = "message-topic", groupId = "message-consumer-group")
    public void consumeMessage(@Payload Message message,
                              @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                              @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                              @Header(KafkaHeaders.OFFSET) long offset) {
        log.info("消费Message对象 - Topic: {}, Partition: {}, Offset: {}",
            topic, partition, offset);
        log.info("Message内容: {}", message);

        // 根据消息类型处理
        switch (message.getType()) {
            case TEXT:
                handleTextMessage(message);
                break;
            case EVENT:
                handleEventMessage(message);
                break;
            case COMMAND:
                handleCommandMessage(message);
                break;
            default:
                log.warn("未知的消息类型: {}", message.getType());
        }
    }

    /**
     * 消费User对象
     */
    @KafkaListener(topics = "user-topic", groupId = "user-consumer-group")
    public void consumeUser(User user,
                           @Header(KafkaHeaders.RECEIVED_KEY) String key) {
        log.info("消费User对象 - UserId: {}, Username: {}, Key: {}",
            user.getUserId(), user.getUsername(), key);

        // 处理用户相关业务
        processUserEvent(user);
    }

    /**
     * 消费Order对象
     */
    @KafkaListener(topics = "order-topic", groupId = "order-consumer-group")
    public void consumeOrder(Order order) {
        log.info("消费Order对象 - OrderId: {}, Status: {}, Amount: {}",
            order.getOrderId(), order.getStatus(), order.getAmount());

        // 处理订单相关业务
        processOrder(order);
    }

    /**
     * 批量消费消息
     * 一次处理多条消息，提高效率
     */
    @KafkaListener(
        topics = "batch-topic",
        groupId = "batch-consumer-group",
        containerFactory = "batchKafkaListenerContainerFactory"
    )
    public void consumeBatch(List<ConsumerRecord<String, Message>> records, Acknowledgment ack) {
        log.info("批量消费 - 收到 {} 条消息", records.size());

        try {
            for (ConsumerRecord<String, Message> record : records) {
                log.info("批量处理消息 - Offset: {}, Value: {}",
                    record.offset(), record.value());
                // 处理每条消息
                processMessage(record.value().toString());
            }

            // 批量确认
            ack.acknowledge();
            log.info("批量消息处理完成，偏移量已提交");

        } catch (Exception e) {
            log.error("批量消息处理失败", e);
            // 不确认，消息将被重新消费
        }
    }

    /**
     * 带条件的消费者
     * 使用RecordFilterStrategy实现条件过滤
     * 注意：Spring Kafka 2.x版本不支持condition属性，需要使用RecordFilterStrategy
     */
    @KafkaListener(
        topics = "conditional-topic",
        groupId = "conditional-consumer-group",
        containerFactory = "kafkaListenerContainerFactory"
    )
    public void conditionalConsume(ConsumerRecord<String, Message> record) {
        // 手动检查条件
        if (record.headers().lastHeader("eventType") != null &&
            "IMPORTANT".equals(new String(record.headers().lastHeader("eventType").value()))) {
            log.info("条件消费者 - 收到重要消息: {}", record.value());
        }
    }

    /**
     * 消费者错误处理
     * 当消费出错时的处理逻辑
     */
    @KafkaListener(
        topics = "error-topic",
        groupId = "error-consumer-group",
        containerFactory = "errorHandlingKafkaListenerContainerFactory"
    )
    public void consumeWithErrorHandling(ConsumerRecord<String, Message> record) {
        try {
            log.info("处理消息: {}", record.value());

            // 模拟处理错误
            if (record.value().getContent().contains("error")) {
                throw new RuntimeException("模拟的处理错误");
            }

            log.info("消息处理成功");

        } catch (Exception e) {
            log.error("消息处理失败，发送到死信队列", e);
            // 错误处理器会自动处理
            throw e;
        }
    }

    // ============= 辅助方法 =============

    private void processMessage(String message) {
        log.debug("处理消息: {}", message);
        // 模拟业务处理
        try {
            Thread.sleep(100);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void handleTextMessage(Message message) {
        log.info("处理文本消息: {}", message.getContent());
    }

    private void handleEventMessage(Message message) {
        log.info("处理事件消息: {}", message.getKey());
    }

    private void handleCommandMessage(Message message) {
        log.info("处理命令消息: {}", message.getContent());
    }

    private void processUserEvent(User user) {
        log.info("处理用户事件 - 用户: {}", user.getUsername());
        // 业务逻辑：更新用户缓存、发送通知等
    }

    private void processOrder(Order order) {
        log.info("处理订单 - 订单号: {}", order.getOrderNo());
        // 业务逻辑：更新库存、发送邮件、记录日志等
    }

    /**
     * 获取消息统计
     */
    public int getMessageCount() {
        return messageCounter.get();
    }

    /**
     * 获取存储的消息
     */
    public ConcurrentHashMap<String, Message> getMessageStore() {
        return messageStore;
    }
}