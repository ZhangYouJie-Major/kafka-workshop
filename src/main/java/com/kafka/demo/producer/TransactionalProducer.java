package com.kafka.demo.producer;

import com.kafka.demo.model.Message;
import com.kafka.demo.model.Order;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;
import java.util.concurrent.ExecutionException;

/**
 * 事务性生产者示例
 *
 * 演示如何使用Kafka事务确保消息的原子性发送
 * 事务保证：要么全部成功，要么全部失败
 *
 * @author Kafka Demo
 */
@Slf4j
@Service
public class TransactionalProducer {

    @Autowired
    @Qualifier("transactionalKafkaTemplate")
    private KafkaTemplate<String, Object> transactionalKafkaTemplate;

    /**
     * 在事务中发送单条消息
     *
     * @param topic 主题
     * @param message 消息
     * @return 发送结果
     */
    @Transactional(transactionManager = "kafkaTransactionManager")
    public SendResult<String, Object> sendInTransaction(String topic, Message message) {
        try {
            log.info("开始事务发送消息 - Topic: {}, Message: {}", topic, message);

            SendResult<String, Object> result = transactionalKafkaTemplate.send(topic, message).get();

            log.info("事务发送成功 - Topic: {}, Partition: {}, Offset: {}",
                topic,
                result.getRecordMetadata().partition(),
                result.getRecordMetadata().offset());

            return result;
        } catch (InterruptedException | ExecutionException e) {
            log.error("事务发送失败 - Topic: {}, Message: {}", topic, message, e);
            throw new RuntimeException("事务发送消息失败", e);
        }
    }

    /**
     * 在事务中发送多条消息
     * 所有消息要么全部成功，要么全部失败
     *
     * @param topic1 主题1
     * @param topic2 主题2
     * @param message1 消息1
     * @param message2 消息2
     */
    @Transactional(transactionManager = "kafkaTransactionManager")
    public void sendMultipleInTransaction(String topic1, String topic2, Message message1, Message message2) {
        try {
            log.info("开始事务发送多条消息");

            // 发送第一条消息
            SendResult<String, Object> result1 = transactionalKafkaTemplate.send(topic1, message1).get();
            log.info("第一条消息发送成功 - Topic: {}, Offset: {}",
                topic1, result1.getRecordMetadata().offset());

            // 发送第二条消息
            SendResult<String, Object> result2 = transactionalKafkaTemplate.send(topic2, message2).get();
            log.info("第二条消息发送成功 - Topic: {}, Offset: {}",
                topic2, result2.getRecordMetadata().offset());

            log.info("事务中的所有消息发送成功");
        } catch (Exception e) {
            log.error("事务发送失败，所有消息将被回滚", e);
            throw new RuntimeException("事务发送消息失败", e);
        }
    }

    /**
     * 使用编程式事务发送消息
     *
     * @param topic 主题
     * @param message 消息
     */
    public void sendWithProgrammaticTransaction(String topic, Message message) {
        log.info("使用编程式事务发送消息");

        transactionalKafkaTemplate.executeInTransaction(operations -> {
            try {
                // 在事务中发送消息
                SendResult<String, Object> result = operations.send(topic, message).get();

                log.info("编程式事务发送成功 - Topic: {}, Offset: {}",
                    topic, result.getRecordMetadata().offset());

                return result;
            } catch (Exception e) {
                log.error("编程式事务发送失败", e);
                throw new RuntimeException("编程式事务发送失败", e);
            }
        });
    }

    /**
     * 模拟订单处理的事务场景
     * 包括：创建订单消息、支付消息、库存扣减消息
     *
     * @param order 订单
     */
    @Transactional(transactionManager = "kafkaTransactionManager")
    public void processOrderTransaction(Order order) {
        try {
            log.info("开始处理订单事务 - OrderId: {}", order.getOrderId());

            // 1. 发送创建订单消息
            Message createOrderMessage = Message.builder()
                    .id(UUID.randomUUID().toString())
                    .key("ORDER_CREATED")
                    .content("订单创建: " + order.getOrderId())
                    .type(Message.MessageType.EVENT)
                    .build();

            transactionalKafkaTemplate.send("order-topic", createOrderMessage).get();
            log.info("订单创建消息发送成功");

            // 2. 发送支付请求消息
            Message paymentMessage = Message.builder()
                    .id(UUID.randomUUID().toString())
                    .key("PAYMENT_REQUEST")
                    .content("支付请求: " + order.getAmount())
                    .type(Message.MessageType.COMMAND)
                    .build();

            transactionalKafkaTemplate.send("payment-topic", paymentMessage).get();
            log.info("支付请求消息发送成功");

            // 3. 发送库存扣减消息
            Message inventoryMessage = Message.builder()
                    .id(UUID.randomUUID().toString())
                    .key("INVENTORY_DEDUCTION")
                    .content("库存扣减: " + order.getItems().size() + " 件商品")
                    .type(Message.MessageType.COMMAND)
                    .build();

            transactionalKafkaTemplate.send("inventory-topic", inventoryMessage).get();
            log.info("库存扣减消息发送成功");

            log.info("订单事务处理完成 - OrderId: {}", order.getOrderId());

        } catch (Exception e) {
            log.error("订单事务处理失败，所有操作将被回滚 - OrderId: {}", order.getOrderId(), e);
            throw new RuntimeException("订单事务处理失败", e);
        }
    }

    /**
     * 模拟事务失败场景
     * 第二条消息会故意失败，导致整个事务回滚
     *
     * @param topic 主题
     */
    @Transactional(transactionManager = "kafkaTransactionManager")
    public void simulateTransactionFailure(String topic) {
        try {
            log.info("模拟事务失败场景");

            // 第一条消息 - 正常发送
            Message message1 = Message.createTextMessage("这条消息会被回滚");
            transactionalKafkaTemplate.send(topic, message1).get();
            log.info("第一条消息发送成功（但会被回滚）");

            // 模拟异常，导致事务回滚
            if (true) {
                throw new RuntimeException("模拟的异常，触发事务回滚");
            }

            // 这条消息永远不会被发送
            Message message2 = Message.createTextMessage("这条消息不会被发送");
            transactionalKafkaTemplate.send(topic, message2).get();

        } catch (Exception e) {
            log.error("事务失败，所有消息被回滚", e);
            throw new RuntimeException("事务失败", e);
        }
    }
}