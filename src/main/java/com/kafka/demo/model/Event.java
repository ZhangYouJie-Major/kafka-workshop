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
 * 事件实体类
 *
 * @author Kafka Demo
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Event implements Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * 事件ID
     */
    @Schema(description = "事件ID", example = "EVT_1735736927341")
    private String eventId;

    /**
     * 事件名称
     */
    @Schema(description = "事件名称", example = "用户登录")
    private String eventName;

    /**
     * 事件类型
     */
    @Schema(description = "事件类型", example = "USER_ACTION")
    private EventType eventType;

    /**
     * 事件源
     */
    @Schema(description = "事件源", example = "USER_001")
    private String source;

    /**
     * 事件目标
     */
    @Schema(description = "事件目标", example = "SYSTEM")
    private String target;

    /**
     * 事件数据
     */
    @Schema(description = "事件数据")
    private Map<String, Object> data;

    /**
     * 事件描述
     */
    @Schema(description = "事件描述", example = "用户从移动端登录系统")
    private String description;

    /**
     * 事件级别
     */
    @Schema(description = "事件级别", example = "INFO")
    private EventLevel level;

    /**
     * 事件时间
     */
    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    @Schema(description = "事件时间", type = "string", pattern = "yyyy-MM-dd HH:mm:ss", example = "2026-01-01 14:48:47")
    private LocalDateTime eventTime;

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
     * 处理结果
     */
    @Schema(description = "处理结果", example = "")
    private String result;

    /**
     * 事件类型枚举
     */
    public enum EventType {
        USER_ACTION,      // 用户行为
        SYSTEM_EVENT,     // 系统事件
        BUSINESS_EVENT,   // 业务事件
        ERROR_EVENT,      // 错误事件
        AUDIT_EVENT,      // 审计事件
        NOTIFICATION      // 通知事件
    }

    /**
     * 事件级别枚举
     */
    public enum EventLevel {
        DEBUG,      // 调试
        INFO,       // 信息
        WARNING,    // 警告
        ERROR,      // 错误
        CRITICAL    // 严重
    }

    /**
     * 处理状态枚举
     */
    public enum ProcessStatus {
        PENDING,    // 待处理
        PROCESSING, // 处理中
        PROCESSED,  // 已处理
        FAILED,     // 失败
        IGNORED     // 忽略
    }

    /**
     * 创建用户行为事件
     */
    public static Event createUserActionEvent(String userId, String action, Map<String, Object> data) {
        return Event.builder()
                .eventId("EVT_" + System.nanoTime())
                .eventName(action)
                .eventType(EventType.USER_ACTION)
                .source(userId)
                .data(data)
                .level(EventLevel.INFO)
                .status(ProcessStatus.PENDING)
                .eventTime(LocalDateTime.now())
                .createTime(LocalDateTime.now())
                .build();
    }

    /**
     * 创建系统事件
     */
    public static Event createSystemEvent(String eventName, EventLevel level, String description) {
        return Event.builder()
                .eventId("SYS_EVT_" + System.nanoTime())
                .eventName(eventName)
                .eventType(EventType.SYSTEM_EVENT)
                .source("SYSTEM")
                .description(description)
                .level(level)
                .status(ProcessStatus.PENDING)
                .eventTime(LocalDateTime.now())
                .createTime(LocalDateTime.now())
                .build();
    }
}