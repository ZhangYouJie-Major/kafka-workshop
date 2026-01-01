package com.kafka.demo.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.time.LocalDateTime;

/**
 * 用户实体类
 *
 * @author Kafka Demo
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class User implements Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * 用户ID
     */
    @Schema(description = "用户ID", example = "USER_001")
    private String userId;

    /**
     * 用户名
     */
    @Schema(description = "用户名", example = "张三")
    private String username;

    /**
     * 邮箱
     */
    @Schema(description = "邮箱", example = "zhangsan@example.com")
    private String email;

    /**
     * 创建时间
     */
    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    @Schema(description = "创建时间", type = "string", pattern = "yyyy-MM-dd HH:mm:ss", example = "2026-01-01 14:48:47")
    private LocalDateTime createTime;

    /**
     * 用户事件类型枚举
     */
    public enum UserEventType {
        CREATED,    // 用户创建
        UPDATED,    // 用户更新
        DELETED,    // 用户删除
        LOGIN,      // 用户登录
        LOGOUT      // 用户登出
    }
}