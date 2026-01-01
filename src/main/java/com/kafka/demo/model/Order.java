package com.kafka.demo.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

/**
 * 订单实体类
 *
 * @author Kafka Demo
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Order implements Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * 订单ID
     */
    @Schema(description = "订单ID", example = "ORDER_1735736927341")
    private String orderId;

    /**
     * 用户ID
     */
    @Schema(description = "用户ID", example = "USER_001")
    private String userId;

    /**
     * 订单编号
     */
    @Schema(description = "订单编号", example = "NO1735736927341")
    private String orderNo;

    /**
     * 订单状态
     */
    @Schema(description = "订单状态", example = "CREATED")
    private OrderStatus status;

    /**
     * 订单金额
     */
    @Schema(description = "订单金额", example = "299.99")
    private BigDecimal amount;

    /**
     * 商品列表
     */
    @Schema(description = "商品列表")
    private List<OrderItem> items;

    /**
     * 收货地址
     */
    @Schema(description = "收货地址", example = "北京市朝阳区xx街道xx号")
    private String shippingAddress;

    /**
     * 支付方式
     */
    @Schema(description = "支付方式", example = "ALIPAY")
    private PaymentMethod paymentMethod;

    /**
     * 支付状态
     */
    @Schema(description = "支付状态", example = "UNPAID")
    private PaymentStatus paymentStatus;

    /**
     * 创建时间
     */
    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    @Schema(description = "创建时间", type = "string", pattern = "yyyy-MM-dd HH:mm:ss", example = "2026-01-01 14:48:47")
    private LocalDateTime createTime;

    /**
     * 更新时间
     */
    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    @Schema(description = "更新时间", type = "string", pattern = "yyyy-MM-dd HH:mm:ss", example = "2026-01-01 14:48:47")
    private LocalDateTime updateTime;

    /**
     * 备注
     */
    @Schema(description = "备注", example = "请尽快发货")
    private String remark;

    /**
     * 订单状态枚举
     */
    public enum OrderStatus {
        CREATED,        // 已创建
        PAID,           // 已支付
        CONFIRMED,      // 已确认
        SHIPPED,        // 已发货
        DELIVERED,      // 已送达
        COMPLETED,      // 已完成
        CANCELLED,      // 已取消
        REFUNDED        // 已退款
    }

    /**
     * 支付方式枚举
     */
    public enum PaymentMethod {
        ALIPAY,         // 支付宝
        WECHAT_PAY,     // 微信支付
        CREDIT_CARD,    // 信用卡
        DEBIT_CARD,     // 借记卡
        CASH_ON_DELIVERY // 货到付款
    }

    /**
     * 支付状态枚举
     */
    public enum PaymentStatus {
        UNPAID,         // 未支付
        PAYING,         // 支付中
        PAID,           // 已支付
        REFUNDING,      // 退款中
        REFUNDED        // 已退款
    }

    /**
     * 订单项
     */
    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class OrderItem {
        @Schema(description = "商品ID", example = "PROD_001")
        private String productId;

        @Schema(description = "商品名称", example = "iPhone 15 Pro")
        private String productName;

        @Schema(description = "商品数量", example = "2")
        private Integer quantity;

        @Schema(description = "商品单价", example = "8999.00")
        private BigDecimal price;

        @Schema(description = "小计金额", example = "17998.00")
        private BigDecimal subtotal;
    }

    /**
     * 创建示例订单
     */
    public static Order createSampleOrder(String userId) {
        return Order.builder()
                .orderId("ORDER_" + System.currentTimeMillis())
                .userId(userId)
                .orderNo("NO" + System.currentTimeMillis())
                .status(OrderStatus.CREATED)
                .amount(new BigDecimal("99.99"))
                .paymentMethod(PaymentMethod.ALIPAY)
                .paymentStatus(PaymentStatus.UNPAID)
                .createTime(LocalDateTime.now())
                .updateTime(LocalDateTime.now())
                .build();
    }
}