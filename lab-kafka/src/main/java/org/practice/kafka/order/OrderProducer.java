package org.practice.kafka.order;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;
import org.springframework.util.concurrent.ListenableFuture;

import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * 订单消息生产者 - 顺序消息示例
 *
 * 【核心目标】
 * 演示如何保证同一订单的消息按顺序发送到同一分区
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OrderProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    /**
     * 订单 Topic
     */
    public static final String ORDER_TOPIC = "order-events";

    /**
     * 发送单个订单事件
     *
     * 【关键】使用 orderId 作为消息 Key
     * Kafka 的分区器会根据 Key 的 Hash 值选择分区
     * 相同 orderId 的消息必定路由到同一分区
     *
     * @param message 订单消息
     */
    public void sendOrderEvent(OrderMessage message) {
        try {
            String messageJson = objectMapper.writeValueAsString(message);
            String key = String.valueOf(message.getOrderId());  // 关键：orderId 作为 Key

            log.info("【发送订单事件】orderId={}, status={}, key={}",
                    message.getOrderId(), message.getStatus(), key);

            // 【核心】send(topic, key, value)
            // key 决定了消息会被路由到哪个分区
            ListenableFuture<SendResult<String, String>> future =
                    kafkaTemplate.send(ORDER_TOPIC, key, messageJson);

            future.addCallback(
                    result -> {
                        log.info("【发送成功】orderId={}, partition={}, offset={}",
                                message.getOrderId(),
                                result.getRecordMetadata().partition(),
                                result.getRecordMetadata().offset());
                    },
                    ex -> {
                        log.error("【发送失败】orderId={}, error={}",
                                message.getOrderId(), ex.getMessage(), ex);
                    }
            );

        } catch (JsonProcessingException e) {
            log.error("【序列化失败】message={}", message, e);
            throw new RuntimeException("消息序列化失败", e);
        }
    }

    /**
     * 发送完整订单生命周期（顺序发送）
     *
     * 【演示】模拟一个订单从创建到完成的完整流程
     *
     * @param orderId 订单 ID
     */
    public void sendOrderLifecycle(Long orderId) {
        log.info("========== 开始发送订单 {} 的完整生命周期 ==========", orderId);

        List<OrderScenario.OrderEvent> events = OrderScenario.createOrderLifecycle(orderId);

        for (OrderScenario.OrderEvent event : events) {
            OrderMessage message = OrderMessage.builder()
                    .orderId(event.getOrderId())
                    .status(event.getStatus())
                    .eventTime(LocalDateTime.now())
                    .remark(event.getRemark())
                    .build();

            sendOrderEvent(message);

            // 模拟实际场景中的时间间隔
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        log.info("========== 订单 {} 生命周期发送完成 ==========", orderId);
    }

    /**
     * 发送打乱顺序的事件（演示乱序问题）
     *
     * 注意：即使发送顺序打乱，由于使用相同的 Key
     * Kafka 仍然会保证同一分区内按发送顺序存储
     *
     * @param orderId 订单 ID
     */
    public void sendScrambledEvents(Long orderId) {
        log.info("========== 发送打乱顺序的订单事件 ==========", orderId);

        List<OrderScenario.OrderEvent> events = OrderScenario.createScrambledEvents(orderId);

        for (OrderScenario.OrderEvent event : events) {
            OrderMessage message = OrderMessage.builder()
                    .orderId(event.getOrderId())
                    .status(event.getStatus())
                    .eventTime(LocalDateTime.now())
                    .remark(event.getRemark())
                    .build();

            sendOrderEvent(message);
        }
    }

    /**
     * 并发发送多个订单（演示同一分区内顺序）
     *
     * 【目的】验证不同订单的消息会被正确路由到不同分区
     * 但同一订单的消息一定在同一分区
     */
    public void sendMultipleOrdersConcurrently(List<Long> orderIds) throws InterruptedException {
        log.info("========== 并发发送 {} 个订单 ==========", orderIds.size());

        CountDownLatch latch = new CountDownLatch(orderIds.size());

        for (Long orderId : orderIds) {
            // 每个订单在独立线程中发送
            new Thread(() -> {
                try {
                    sendOrderLifecycle(orderId);
                } finally {
                    latch.countDown();
                }
            }, "order-sender-" + orderId).start();
        }

        // 等待所有订单发送完成
        latch.await(30, TimeUnit.SECONDS);
        log.info("========== 所有订单发送完成 ==========");
    }

    /**
     * 发送带自定义分区的消息
     *
     * 【高级用法】直接指定分区
     * 适用场景：需要精确控制分区分配
     *
     * @param message 消息
     * @param partition 指定分区
     */
    public void sendToSpecificPartition(OrderMessage message, int partition) {
        try {
            String messageJson = objectMapper.writeValueAsString(message);
            String key = String.valueOf(message.getOrderId());

            // 直接指定分区
            ProducerRecord<String, String> record =
                    new ProducerRecord<>(ORDER_TOPIC, partition, key, messageJson);

            kafkaTemplate.send(record);

            log.info("【发送到指定分区】orderId={}, partition={}",
                    message.getOrderId(), partition);

        } catch (JsonProcessingException e) {
            log.error("【序列化失败】", e);
        }
    }
}
