package com.kafka.demo.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.time.LocalDateTime;
import java.util.Map;

/**
 * 通用消息实体类
 *
 * @author Kafka Demo
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Message implements Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * 消息ID
     */
    @Schema(description = "消息ID", example = "MSG_1735736927341")
    private String id;

    /**
     * 消息主题
     */
    @Schema(description = "消息主题", example = "demo-topic")
    private String topic;

    /**
     * 消息键
     */
    @Schema(description = "消息键", example = "msg-key-001")
    private String key;

    /**
     * 消息内容
     */
    @Schema(description = "消息内容", example = "这是一条测试消息")
    private String content;

    /**
     * 消息类型
     */
    @Schema(description = "消息类型", example = "TEXT")
    private MessageType type;

    /**
     * 发送者
     */
    @Schema(description = "发送者", example = "USER_001")
    private String sender;

    /**
     * 接收者
     */
    @Schema(description = "接收者", example = "USER_002")
    private String receiver;

    /**
     * 消息头信息
     */
    @Schema(description = "消息头信息")
    private Map<String, String> headers;

    /**
     * 分区
     */
    @Schema(description = "分区号", example = "0")
    private Integer partition;

    /**
     * 偏移量
     */
    @Schema(description = "偏移量", example = "12345")
    private Long offset;

    /**
     * 时间戳
     */
    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    @Schema(description = "时间戳", type = "string", pattern = "yyyy-MM-dd HH:mm:ss", example = "2026-01-01 14:48:47")
    private LocalDateTime timestamp;

    /**
     * 创建时间
     */
    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    @Schema(description = "创建时间", type = "string", pattern = "yyyy-MM-dd HH:mm:ss", example = "2026-01-01 14:48:47")
    private LocalDateTime createTime;

    /**
     * 处理状态
     */
    @Schema(description = "处理状态", example = "PENDING")
    private ProcessStatus status;

    /**
     * 重试次数
     */
    @Schema(description = "重试次数", example = "0")
    private Integer retryCount;

    /**
     * 错误信息
     */
    @Schema(description = "错误信息", example = "")
    private String errorMessage;

    /**
     * 消息类型枚举
     */
    public enum MessageType {
        TEXT,       // 文本消息
        JSON,       // JSON消息
        EVENT,      // 事件消息
        COMMAND,    // 命令消息
        NOTIFICATION // 通知消息
    }

    /**
     * 处理状态枚举
     */
    public enum ProcessStatus {
        PENDING,    // 待处理
        PROCESSING, // 处理中
        SUCCESS,    // 成功
        FAILED,     // 失败
        RETRY       // 重试
    }

    /**
     * 创建文本消息
     */
    public static Message createTextMessage(String content) {
        return Message.builder()
                .content(content)
                .type(MessageType.TEXT)
                .status(ProcessStatus.PENDING)
                .createTime(LocalDateTime.now())
                .timestamp(LocalDateTime.now())
                .retryCount(0)
                .build();
    }

    /**
     * 创建事件消息
     */
    public static Message createEventMessage(String eventName, String content) {
        return Message.builder()
                .key(eventName)
                .content(content)
                .type(MessageType.EVENT)
                .status(ProcessStatus.PENDING)
                .createTime(LocalDateTime.now())
                .timestamp(LocalDateTime.now())
                .retryCount(0)
                .build();
    }
}