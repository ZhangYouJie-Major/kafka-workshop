package com.kafka.demo.service;

import com.kafka.demo.model.Event;
import com.kafka.demo.model.Message;
import com.kafka.demo.model.Order;
import com.kafka.demo.model.User;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.support.SendResult;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.UUID;
import org.springframework.util.concurrent.ListenableFuture;

/**
 * Kafka生产者服务
 *
 * 提供统一的消息发送接口，封装各种发送场景
 *
 * @author Kafka Demo
 */
@Slf4j
@Service
public class ProducerService {

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    /**
     * 发送消息对象
     */
    public ListenableFuture<SendResult<String, Object>> sendMessage(String topic, Message message) {
        message.setId(UUID.randomUUID().toString());
        message.setTimestamp(LocalDateTime.now());

        log.info("发送消息 - Topic: {}, MessageId: {}, Type: {}",
            topic, message.getId(), message.getType());

        return kafkaTemplate.send(topic, message);
    }

    /**
     * 发送用户消息
     */
    public ListenableFuture<SendResult<String, Object>> sendUserMessage(User user, User.UserEventType eventType) {
        Message message = Message.builder()
                .id(UUID.randomUUID().toString())
                .key(eventType.name())
                .content("用户事件: " + eventType.name())
                .type(Message.MessageType.EVENT)
                .timestamp(LocalDateTime.now())
                .build();

        // 添加用户数据到消息头
        Headers headers = new RecordHeaders();
        headers.add("userId", user.getUserId().getBytes(StandardCharsets.UTF_8));
        headers.add("eventType", eventType.name().getBytes(StandardCharsets.UTF_8));

        ProducerRecord<String, Object> record = new ProducerRecord<>(
            "user-topic",
            null,
            user.getUserId(),
            user,
            headers
        );

        log.info("发送用户消息 - UserId: {}, EventType: {}", user.getUserId(), eventType);

        return kafkaTemplate.send(record);
    }

    /**
     * 发送订单消息
     */
    public ListenableFuture<SendResult<String, Object>> sendOrderMessage(Order order) {
        log.info("发送订单消息 - OrderId: {}, Status: {}, Amount: {}",
            order.getOrderId(), order.getStatus(), order.getAmount());

        // 根据订单ID作为key，保证同一订单的消息发送到同一分区
        return kafkaTemplate.send("order-topic", order.getOrderId(), order);
    }

    /**
     * 发送事件消息
     */
    public ListenableFuture<SendResult<String, Object>> sendEventMessage(Event event) {
        log.info("发送事件消息 - EventId: {}, EventName: {}, EventType: {}",
            event.getEventId(), event.getEventName(), event.getEventType());

        return kafkaTemplate.send("event-topic", event.getEventId(), event);
    }

    /**
     * 发送带Header的消息
     */
    public void sendMessageWithHeaders(String topic, Object data, String key, java.util.Map<String, String> headers) {
        org.springframework.messaging.Message<Object> message = MessageBuilder
                .withPayload(data)
                .setHeader(KafkaHeaders.TOPIC, topic)
                .setHeader(KafkaHeaders.KEY, key)
                .setHeader(KafkaHeaders.TIMESTAMP, System.currentTimeMillis())
                .copyHeaders(headers)
                .build();

        log.info("发送带Header的消息 - Topic: {}, Key: {}, Headers: {}",
            topic, key, headers);

        kafkaTemplate.send(message);
    }

    /**
     * 发送到指定分区
     */
    public void sendToPartition(String topic, int partition, String key, Object data) {
        log.info("发送到指定分区 - Topic: {}, Partition: {}, Key: {}",
            topic, partition, key);

        kafkaTemplate.send(topic, partition, key, data);
    }

    /**
     * 批量发送消息
     */
    public void sendBatchMessages(String topic, java.util.List<Message> messages) {
        log.info("批量发送 {} 条消息到主题: {}", messages.size(), topic);

        messages.forEach(message -> {
            message.setId(UUID.randomUUID().toString());
            message.setTimestamp(LocalDateTime.now());
            kafkaTemplate.send(topic, message);
        });

        log.info("批量发送完成");
    }

    /**
     * 发送延迟消息（通过设置timestamp实现）
     */
    public void sendDelayedMessage(String topic, Object data, long delayMillis) {
        long timestamp = System.currentTimeMillis() + delayMillis;

        ProducerRecord<String, Object> record = new ProducerRecord<>(
            topic,
            null,
            timestamp,
            null,
            data
        );

        log.info("发送延迟消息 - Topic: {}, Delay: {}ms", topic, delayMillis);

        kafkaTemplate.send(record);
    }

    /**
     * 发送大消息（分片发送）
     */
    public void sendLargeMessage(String topic, String largeContent) {
        int chunkSize = 1024; // 每片1KB
        int totalChunks = (largeContent.length() + chunkSize - 1) / chunkSize;
        String messageId = UUID.randomUUID().toString();

        log.info("发送大消息 - MessageId: {}, Size: {} bytes, Chunks: {}",
            messageId, largeContent.length(), totalChunks);

        for (int i = 0; i < totalChunks; i++) {
            int start = i * chunkSize;
            int end = Math.min(start + chunkSize, largeContent.length());
            String chunk = largeContent.substring(start, end);

            Headers headers = new RecordHeaders();
            headers.add("messageId", messageId.getBytes(StandardCharsets.UTF_8));
            headers.add("chunkIndex", String.valueOf(i).getBytes(StandardCharsets.UTF_8));
            headers.add("totalChunks", String.valueOf(totalChunks).getBytes(StandardCharsets.UTF_8));

            ProducerRecord<String, Object> record = new ProducerRecord<>(
                topic,
                null,
                messageId,
                chunk,
                headers
            );

            kafkaTemplate.send(record);
        }

        log.info("大消息发送完成 - MessageId: {}", messageId);
    }

    /**
     * 发送文本消息
     */
    public void sendTextMessage(String topic, String content) {
        Message message = Message.createTextMessage(content);
        sendMessage(topic, message);
    }

    /**
     * 发送事件消息
     */
    public void sendEventMessage(String topic, String eventName, String content) {
        Message message = Message.createEventMessage(eventName, content);
        sendMessage(topic, message);
    }
}