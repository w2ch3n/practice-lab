package org.practice.kafka.order;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * 订单消息 DTO
 *
 * 【顺序消息场景】
 * 订单的生命周期：创建 → 支付 → 发货 → 完成
 * 这些消息必须按顺序处理，否则业务逻辑会出错
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OrderMessage {

    /**
     * 订单 ID（作为消息 Key）
     *
     * 【关键】这是保证顺序的核心！
     * 相同 orderId 的消息会被路由到同一分区
     */
    private Long orderId;

    /**
     * 订单状态
     */
    private OrderStatus status;

    /**
     * 状态变更时间
     */
    private LocalDateTime eventTime;

    /**
     * 订单金额
     */
    private BigDecimal amount;

    /**
     * 备注
     */
    private String remark;

    /**
     * 订单状态枚举
     */
    public enum OrderStatus {
        CREATED("创建"),
        PAID("已支付"),
        SHIPPED("已发货"),
        COMPLETED("已完成"),
        CANCELLED("已取消");

        private final String description;

        OrderStatus(String description) {
            this.description = description;
        }

        public String getDescription() {
            return description;
        }
    }
}
