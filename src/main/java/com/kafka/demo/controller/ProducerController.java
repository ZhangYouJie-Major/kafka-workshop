package com.kafka.demo.controller;

import com.kafka.demo.model.Message;
import com.kafka.demo.model.Order;
import com.kafka.demo.model.User;
import com.kafka.demo.producer.BasicProducer;
import com.kafka.demo.producer.TransactionalProducer;
import com.kafka.demo.service.ProducerService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.support.SendResult;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.util.concurrent.ListenableFuture;

/**
 * 生产者控制器
 *
 * 提供REST API接口来发送各种类型的消息
 *
 * @author Kafka Demo
 */
@Slf4j
@RestController
@RequestMapping("/api/producer")
@Tag(name = "生产者API", description = "Kafka生产者相关接口")
public class ProducerController {

    @Autowired
    private ProducerService producerService;

    @Autowired
    private BasicProducer basicProducer;

    @Autowired
    private TransactionalProducer transactionalProducer;

    /**
     * 发送文本消息
     */
    @PostMapping("/send/text")
    @Operation(summary = "发送文本消息", description = "发送简单的文本消息到指定主题")
    public ResponseEntity<Map<String, Object>> sendTextMessage(
            @Parameter(description = "主题名称", required = true) @RequestParam String topic,
            @Parameter(description = "消息内容", required = true) @RequestParam String content) {

        log.info("接收到发送文本消息请求 - Topic: {}, Content: {}", topic, content);

        Message message = Message.createTextMessage(content);
        ListenableFuture<SendResult<String, Object>> future = producerService.sendMessage(topic, message);

        Map<String, Object> response = new HashMap<>();
        try {
            SendResult<String, Object> result = future.get();
            response.put("success", true);
            response.put("messageId", message.getId());
            response.put("partition", result.getRecordMetadata().partition());
            response.put("offset", result.getRecordMetadata().offset());
            response.put("timestamp", result.getRecordMetadata().timestamp());

            log.info("消息发送成功 - MessageId: {}", message.getId());
            return ResponseEntity.ok(response);

        } catch (Exception e) {
            log.error("消息发送失败", e);
            response.put("success", false);
            response.put("error", e.getMessage());
            return ResponseEntity.internalServerError().body(response);
        }
    }

    /**
     * 发送JSON消息
     */
    @PostMapping("/send/json")
    @Operation(summary = "发送JSON消息", description = "发送结构化的JSON消息")
    public ResponseEntity<Map<String, Object>> sendJsonMessage(
            @Parameter(description = "主题名称", required = true) @RequestParam String topic,
            @Parameter(description = "消息对象", required = true) @RequestBody Message message) {

        log.info("接收到发送JSON消息请求 - Topic: {}, Message: {}", topic, message);

        if (message.getId() == null) {
            message.setId(UUID.randomUUID().toString());
        }

        ListenableFuture<SendResult<String, Object>> future = producerService.sendMessage(topic, message);

        Map<String, Object> response = new HashMap<>();
        try {
            SendResult<String, Object> result = future.get();
            response.put("success", true);
            response.put("message", message);
            Map<String, Object> metadata = new HashMap<>();
            metadata.put("partition", result.getRecordMetadata().partition());
            metadata.put("offset", result.getRecordMetadata().offset());
            response.put("metadata", metadata);

            return ResponseEntity.ok(response);

        } catch (Exception e) {
            log.error("JSON消息发送失败", e);
            response.put("success", false);
            response.put("error", e.getMessage());
            return ResponseEntity.internalServerError().body(response);
        }
    }

    /**
     * 发送用户消息
     */
    @PostMapping("/send/user")
    @Operation(summary = "发送用户消息", description = "发送用户相关事件消息")
    public ResponseEntity<Map<String, Object>> sendUserMessage(
            @Parameter(description = "用户对象", required = true) @RequestBody User user,
            @Parameter(description = "事件类型", required = false) @RequestParam(defaultValue = "USER_UPDATED") User.UserEventType eventType) {

        log.info("发送用户消息 - UserId: {}, EventType: {}", user.getUserId(), eventType);

        ListenableFuture<SendResult<String, Object>> future = producerService.sendUserMessage(user, eventType);

        return buildResponse(future, "用户消息");
    }

    /**
     * 发送订单消息
     */
    @PostMapping("/send/order")
    @Operation(summary = "发送订单消息", description = "发送订单相关消息")
    public ResponseEntity<Map<String, Object>> sendOrderMessage(@RequestBody Order order) {

        log.info("发送订单消息 - OrderId: {}", order.getOrderId());

        if (order.getOrderId() == null) {
            order.setOrderId("ORDER_" + System.currentTimeMillis());
        }

        ListenableFuture<SendResult<String, Object>> future = producerService.sendOrderMessage(order);

        return buildResponse(future, "订单消息");
    }

    /**
     * 批量发送消息
     */
    @PostMapping("/send/batch")
    @Operation(summary = "批量发送消息", description = "批量发送多条消息")
    public ResponseEntity<Map<String, Object>> sendBatchMessages(
            @Parameter(description = "主题名称", required = true) @RequestParam String topic,
            @Parameter(description = "消息列表", required = true) @RequestBody List<Message> messages) {

        log.info("批量发送 {} 条消息到主题: {}", messages.size(), topic);

        producerService.sendBatchMessages(topic, messages);

        Map<String, Object> response = new HashMap<>();
        response.put("success", true);
        response.put("count", messages.size());
        response.put("topic", topic);

        return ResponseEntity.ok(response);
    }

    /**
     * 发送带分区的消息
     */
    @PostMapping("/send/partition")
    @Operation(summary = "发送到指定分区", description = "发送消息到指定的分区")
    public ResponseEntity<Map<String, Object>> sendToPartition(
            @RequestParam String topic,
            @RequestParam int partition,
            @RequestParam String content) {

        log.info("发送消息到指定分区 - Topic: {}, Partition: {}", topic, partition);

        Message message = Message.createTextMessage(content);
        basicProducer.sendToPartition(topic, partition, message);

        Map<String, Object> response = new HashMap<>();
        response.put("success", true);
        response.put("topic", topic);
        response.put("partition", partition);
        response.put("message", message);

        return ResponseEntity.ok(response);
    }

    /**
     * 发送事务消息
     */
    @PostMapping("/send/transaction")
    @Operation(summary = "发送事务消息", description = "在事务中发送消息，保证原子性")
    public ResponseEntity<Map<String, Object>> sendTransactionalMessage(
            @RequestParam String topic,
            @RequestBody Message message) {

        log.info("发送事务消息 - Topic: {}", topic);

        Map<String, Object> response = new HashMap<>();
        try {
            SendResult<String, Object> result = transactionalProducer.sendInTransaction(topic, message);

            response.put("success", true);
            response.put("transactional", true);
            response.put("partition", result.getRecordMetadata().partition());
            response.put("offset", result.getRecordMetadata().offset());

            return ResponseEntity.ok(response);

        } catch (Exception e) {
            log.error("事务消息发送失败", e);
            response.put("success", false);
            response.put("error", e.getMessage());
            return ResponseEntity.internalServerError().body(response);
        }
    }

    /**
     * 测试批量发送
     */
    @PostMapping("/test/batch")
    @Operation(summary = "测试批量发送", description = "生成并发送指定数量的测试消息")
    public ResponseEntity<Map<String, Object>> testBatchSend(
            @RequestParam(defaultValue = "demo-topic") String topic,
            @RequestParam(defaultValue = "100") int count) {

        log.info("测试批量发送 {} 条消息", count);

        basicProducer.sendBatch(topic, count);

        Map<String, Object> response = new HashMap<>();
        response.put("success", true);
        response.put("topic", topic);
        response.put("count", count);

        return ResponseEntity.ok(response);
    }

    /**
     * 获取生产者状态
     */
    @GetMapping("/status")
    @Operation(summary = "获取生产者状态", description = "获取生产者的运行状态信息")
    public ResponseEntity<Map<String, Object>> getProducerStatus() {
        Map<String, Object> status = new HashMap<>();
        status.put("status", "running");
        status.put("timestamp", System.currentTimeMillis());

        return ResponseEntity.ok(status);
    }

    // 辅助方法：构建响应
    private ResponseEntity<Map<String, Object>> buildResponse(
            ListenableFuture<SendResult<String, Object>> future, String messageType) {

        Map<String, Object> response = new HashMap<>();
        try {
            SendResult<String, Object> result = future.get();
            response.put("success", true);
            response.put("type", messageType);
            response.put("partition", result.getRecordMetadata().partition());
            response.put("offset", result.getRecordMetadata().offset());
            response.put("timestamp", result.getRecordMetadata().timestamp());

            return ResponseEntity.ok(response);

        } catch (Exception e) {
            log.error("{} 发送失败", messageType, e);
            response.put("success", false);
            response.put("error", e.getMessage());
            return ResponseEntity.internalServerError().body(response);
        }
    }
}