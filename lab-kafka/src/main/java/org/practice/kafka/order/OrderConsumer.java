package org.practice.kafka.order;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.practice.kafka.order.OrderMessage.OrderStatus;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 订单消息消费者 - 顺序消息处理示例
 *
 * 【核心目标】
 * 演示如何正确处理顺序消息
 * 验证同一订单的消息按顺序被消费
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OrderConsumer {

    private final ObjectMapper objectMapper;

    /**
     * 记录每个订单的当前状态（用于验证顺序）
     */
    private final Map<Long, OrderStatus> orderCurrentStatus = new ConcurrentHashMap<>();

    /**
     * 统计处理的消息数
     */
    private final AtomicInteger processedCount = new AtomicInteger(0);

    /**
     * 消费订单事件
     *
     * 【关键配置】
     * - 使用 kafkaListenerContainerFactory（已配置手动提交）
     * - 单线程消费，保证同一分区内按顺序处理
     *
     * 【顺序保证机制】
     * 1. Kafka 保证同一分区的消息按顺序投递
     * 2. 消费者逐条处理，不会并行
     * 3. 手动提交，成功后才提交 offset
     */
    @KafkaListener(
            topics = "order-events",
            groupId = "order-consumer-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeOrderEvent(ConsumerRecord<String, String> record, Acknowledgment ack) {
        String key = record.key();
        int partition = record.partition();
        long offset = record.offset();

        try {
            // 解析消息
            OrderMessage message = objectMapper.readValue(record.value(), OrderMessage.class);
            Long orderId = message.getOrderId();

            log.info("【收到消息】orderId={}, status={}, partition={}, offset={}",
                    orderId, message.getStatus(), partition, offset);

            // ========================================
            // 【核心：验证并处理顺序消息】
            // ========================================
            boolean valid = validateAndProcess(message);

            if (valid) {
                // 处理成功，手动提交 offset
                ack.acknowledge();
                processedCount.incrementAndGet();

                log.info("【处理成功】orderId={}, 当前状态={}, 已处理消息数={}",
                        orderId, orderCurrentStatus.get(orderId), processedCount.get());
            } else {
                // 状态流转异常，记录但不跳过
                // 根据业务策略决定是否提交
                log.warn("【状态异常】orderId={}, 收到={}, 预期下一个状态不符，但仍然处理",
                        orderId, message.getStatus());

                // 如果要严格校验，可以不提交 ack，让消息重新消费
                ack.acknowledge();  // 这里选择继续处理
            }

        } catch (Exception e) {
            log.error("【消费异常】partition={}, offset={}, error={}",
                    partition, offset, e.getMessage(), e);

            // 异常时可以选择：
            // 1. 不提交 ack，消息会重新消费
            // 2. 提交 ack，跳过这条消息
            // 这里选择不提交，让消息重新消费
            // ack.acknowledge();
        }
    }

    /**
     * 验证并处理订单状态变更
     *
     * 【核心逻辑】
     * 检查状态流转是否符合预期顺序
     *
     * @param message 订单消息
     * @return 状态流转是否合法
     */
    private boolean validateAndProcess(OrderMessage message) {
        Long orderId = message.getOrderId();
        OrderStatus newStatus = message.getStatus();
        OrderStatus currentStatus = orderCurrentStatus.get(orderId);

        // 首次收到该订单的消息
        if (currentStatus == null) {
            if (newStatus == OrderStatus.CREATED) {
                orderCurrentStatus.put(orderId, newStatus);
                log.info("【订单创建】orderId={}, status={}", orderId, newStatus);
                return true;
            } else {
                log.warn("【顺序异常】订单 {} 第一次收到消息就是 {}，预期应为 CREATED",
                        orderId, newStatus);
                // 仍然记录状态，便于后续处理
                orderCurrentStatus.put(orderId, newStatus);
                return false;
            }
        }

        // 验证状态流转是否合法
        boolean valid = isValidTransition(currentStatus, newStatus);

        if (valid) {
            orderCurrentStatus.put(orderId, newStatus);
            log.info("【状态变更】orderId={}, {} → {}",
                    orderId, currentStatus, newStatus);
        } else {
            log.warn("【状态流转异常】orderId={}, {} → {} (不合法)",
                    orderId, currentStatus, newStatus);
            // 更新状态但标记异常
            orderCurrentStatus.put(orderId, newStatus);
        }

        return valid;
    }

    /**
     * 验证状态流转是否合法
     *
     * 合法的状态流转：
     * CREATED → PAID → SHIPPED → COMPLETED
     * 或任意状态 → CANCELLED
     */
    private boolean isValidTransition(OrderStatus current, OrderStatus next) {
        if (next == OrderStatus.CANCELLED) {
            return true;  // 任意状态都可以取消
        }

        return switch (current) {
            case CREATED -> next == OrderStatus.PAID;
            case PAID -> next == OrderStatus.SHIPPED;
            case SHIPPED -> next == OrderStatus.COMPLETED;
            case COMPLETED, CANCELLED -> false;  // 已完成或已取消，不能再变更
        };
    }

    /**
     * 获取订单当前状态
     */
    public OrderStatus getOrderStatus(Long orderId) {
        return orderCurrentStatus.get(orderId);
    }

    /**
     * 获取已处理消息数
     */
    public int getProcessedCount() {
        return processedCount.get();
    }

    /**
     * 重置状态（用于测试）
     */
    public void reset() {
        orderCurrentStatus.clear();
        processedCount.set(0);
        log.info("【状态已重置】");
    }
}
