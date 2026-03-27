package org.practice.kafka.order;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

/**
 * 订单模拟数据
 *
 * 用于演示顺序消息场景
 */
public class OrderScenario {

    /**
     * 订单状态流转场景
     * 模拟一个订单从创建到完成的完整生命周期
     */
    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class OrderEvent {
        private Long orderId;
        private OrderMessage.OrderStatus status;
        private String remark;
    }

    /**
     * 生成模拟订单事件序列
     *
     * @param orderId 订单 ID
     * @return 完整的订单状态流转
     */
    public static List<OrderEvent> createOrderLifecycle(Long orderId) {
        return List.of(
                new OrderEvent(orderId, OrderMessage.OrderStatus.CREATED, "用户下单"),
                new OrderEvent(orderId, OrderMessage.OrderStatus.PAID, "用户支付成功"),
                new OrderEvent(orderId, OrderMessage.OrderStatus.SHIPPED, "商家发货"),
                new OrderEvent(orderId, OrderMessage.OrderStatus.COMPLETED, "用户确认收货")
        );
    }

    /**
     * 创建打乱顺序的事件（演示乱序问题）
     */
    public static List<OrderEvent> createScrambledEvents(Long orderId) {
        return List.of(
                new OrderEvent(orderId, OrderMessage.OrderStatus.SHIPPED, "商家发货"),
                new OrderEvent(orderId, OrderMessage.OrderStatus.CREATED, "用户下单"),
                new OrderEvent(orderId, OrderMessage.OrderStatus.COMPLETED, "用户确认收货"),
                new OrderEvent(orderId, OrderMessage.OrderStatus.PAID, "用户支付成功")
        );
    }
}
