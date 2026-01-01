package com.kafka.demo.producer;

import com.kafka.demo.model.Message;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.UUID;
import org.springframework.util.concurrent.ListenableFuture;
import org.springframework.util.concurrent.ListenableFutureCallback;
import java.util.concurrent.ExecutionException;

/**
 * 基础生产者示例
 *
 * 演示同步发送和异步发送消息的基本用法
 *
 * @author Kafka Demo
 */
@Slf4j
@Service
public class BasicProducer {

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    /**
     * 同步发送消息
     *
     * @param topic 主题
     * @param message 消息
     * @return 发送结果
     */
    public SendResult<String, Object> sendSync(String topic, Message message) {
        try {
            // 同步发送 - 阻塞直到消息发送成功
            SendResult<String, Object> result = kafkaTemplate.send(topic, message).get();

            log.info("同步发送成功 - Topic: {}, Partition: {}, Offset: {}, Message: {}",
                topic,
                result.getRecordMetadata().partition(),
                result.getRecordMetadata().offset(),
                message);

            return result;
        } catch (InterruptedException | ExecutionException e) {
            log.error("同步发送失败 - Topic: {}, Message: {}", topic, message, e);
            throw new RuntimeException("同步发送消息失败", e);
        }
    }

    /**
     * 同步发送带Key的消息
     *
     * @param topic 主题
     * @param key 消息键
     * @param message 消息
     * @return 发送结果
     */
    public SendResult<String, Object> sendSyncWithKey(String topic, String key, Message message) {
        try {
            // 带key的消息会根据key进行分区
            SendResult<String, Object> result = kafkaTemplate.send(topic, key, message).get();

            log.info("同步发送成功(带Key) - Topic: {}, Key: {}, Partition: {}, Offset: {}",
                topic, key,
                result.getRecordMetadata().partition(),
                result.getRecordMetadata().offset());

            return result;
        } catch (InterruptedException | ExecutionException e) {
            log.error("同步发送失败(带Key) - Topic: {}, Key: {}", topic, key, e);
            throw new RuntimeException("同步发送消息失败", e);
        }
    }

    /**
     * 异步发送消息
     *
     * @param topic 主题
     * @param message 消息
     */
    public void sendAsync(String topic, Message message) {
        // 异步发送 - 立即返回，不阻塞
        ListenableFuture<SendResult<String, Object>> future = kafkaTemplate.send(topic, message);

        // 添加回调处理
        future.addCallback(new ListenableFutureCallback<SendResult<String, Object>>() {
            @Override
            public void onSuccess(SendResult<String, Object> result) {
                log.info("异步发送成功 - Topic: {}, Partition: {}, Offset: {}, Message: {}",
                    topic,
                    result.getRecordMetadata().partition(),
                    result.getRecordMetadata().offset(),
                    message);
            }

            @Override
            public void onFailure(Throwable ex) {
                log.error("异步发送失败 - Topic: {}, Message: {}", topic, message, ex);
            }
        });
    }

    /**
     * 异步发送带回调的消息
     *
     * @param topic 主题
     * @param message 消息
     * @param successCallback 成功回调
     * @param failureCallback 失败回调
     */
    public void sendAsyncWithCallback(String topic, Message message,
                                     java.util.function.Consumer<SendResult<String, Object>> successCallback,
                                     java.util.function.Consumer<Throwable> failureCallback) {
        ListenableFuture<SendResult<String, Object>> future = kafkaTemplate.send(topic, message);

        future.addCallback(new ListenableFutureCallback<SendResult<String, Object>>() {
            @Override
            public void onSuccess(SendResult<String, Object> result) {
                if (successCallback != null) {
                    successCallback.accept(result);
                }
            }

            @Override
            public void onFailure(Throwable ex) {
                if (failureCallback != null) {
                    failureCallback.accept(ex);
                }
            }
        });
    }

    /**
     * 发送到指定分区
     *
     * @param topic 主题
     * @param partition 分区
     * @param message 消息
     */
    public void sendToPartition(String topic, int partition, Message message) {
        kafkaTemplate.send(topic, partition, null, message)
            .addCallback(new ListenableFutureCallback<SendResult<String, Object>>() {
                @Override
                public void onSuccess(SendResult<String, Object> result) {
                    log.info("发送到指定分区成功 - Topic: {}, Partition: {}, Offset: {}",
                        topic, partition, result.getRecordMetadata().offset());
                }

                @Override
                public void onFailure(Throwable ex) {
                    log.error("发送到指定分区失败 - Topic: {}, Partition: {}", topic, partition, ex);
                }
            });
    }

    /**
     * 批量发送消息示例
     *
     * @param topic 主题
     * @param count 消息数量
     */
    public void sendBatch(String topic, int count) {
        log.info("开始批量发送 {} 条消息到主题: {}", count, topic);

        for (int i = 0; i < count; i++) {
            Message message = Message.builder()
                    .id(UUID.randomUUID().toString())
                    .content("批量消息 #" + i)
                    .type(Message.MessageType.TEXT)
                    .build();

            sendAsync(topic, message);
        }

        log.info("批量发送完成");
    }

    /**
     * 发送简单文本消息
     *
     * @param topic 主题
     * @param content 消息内容
     */
    public void sendSimpleMessage(String topic, String content) {
        Message message = Message.createTextMessage(content);
        message.setId(UUID.randomUUID().toString());
        sendAsync(topic, message);
    }
}