package org.practice.kafka.order;

import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.test.context.ActiveProfiles;

import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * 顺序消息测试
 */
@Slf4j
@SpringBootTest
@ActiveProfiles("test")
class OrderSequenceTest {

    @Autowired
    private OrderProducer orderProducer;

    @Autowired
    private OrderConsumer orderConsumer;

    @Autowired
    private KafkaListenerEndpointRegistry registry;

    @BeforeEach
    void setUp() {
        // 等待消费者就绪
        for (MessageListenerContainer container : registry.getListenerContainers()) {
            while (!container.isRunning()) {
                try {
                    Thread.sleep(100);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }
        // 重置状态
        orderConsumer.reset();
        log.info("========================================");
        log.info("消费者就绪，开始测试...");
        log.info("========================================");
    }

    /**
     * 测试单个订单的顺序消费
     */
    @Test
    void testSingleOrderSequence() throws InterruptedException {
        log.info("========== 测试单个订单顺序消费 ==========");

        Long orderId = 10001L;
        orderProducer.sendOrderLifecycle(orderId);

        // 等待消费完成
        TimeUnit.SECONDS.sleep(3);

        // 验证最终状态
        OrderMessage.OrderStatus finalStatus = orderConsumer.getOrderStatus(orderId);
        log.info("订单 {} 最终状态: {}", orderId, finalStatus);

        // 预期状态应为 COMPLETED
        assert finalStatus == OrderMessage.OrderStatus.COMPLETED :
                "预期状态为 COMPLETED，实际为 " + finalStatus;

        log.info("========== 测试通过！顺序正确 ==========");
    }

    /**
     * 测试打乱顺序发送（验证 Kafka 分区内的顺序保证）
     *
     * 注意：虽然发送顺序打乱，但由于使用相同的 Key
     * 消息仍然按发送顺序存储在分区内
     */
    @Test
    void testScrambledOrder() throws InterruptedException {
        log.info("========== 测试打乱顺序发送 ==========");

        Long orderId = 10002L;
        orderProducer.sendScrambledEvents(orderId);

        // 等待消费完成
        TimeUnit.SECONDS.sleep(3);

        OrderMessage.OrderStatus finalStatus = orderConsumer.getOrderStatus(orderId);
        log.info("订单 {} 最终状态: {}", orderId, finalStatus);

        log.info("========== 测试完成 ==========");
    }

    /**
     * 测试多个订单并发发送
     */
    @Test
    void testMultipleOrdersConcurrently() throws InterruptedException {
        log.info("========== 测试多个订单并发发送 ==========");

        List<Long> orderIds = List.of(20001L, 20002L, 20003L);
        orderProducer.sendMultipleOrdersConcurrently(orderIds);

        // 等待消费完成
        TimeUnit.SECONDS.sleep(10);

        // 验证所有订单状态
        for (Long orderId : orderIds) {
            OrderMessage.OrderStatus status = orderConsumer.getOrderStatus(orderId);
            log.info("订单 {} 最终状态: {}", orderId, status);
        }

        log.info("已处理总消息数: {}", orderConsumer.getProcessedCount());
        log.info("========== 测试完成 ==========");
    }
}
