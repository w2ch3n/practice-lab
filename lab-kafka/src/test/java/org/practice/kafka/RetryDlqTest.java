package org.practice.kafka;

import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.practice.kafka.consumer.dlq.RetryConsumer;
import org.practice.kafka.producer.dlq.RetryProducer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.test.context.ActiveProfiles;

import java.util.concurrent.TimeUnit;

/**
 * 重试和死信队列测试
 *
 * 【测试目标】
 * 1. 验证消息重试机制
 * 2. 验证死信队列自动转发
 * 3. 观察重试次数和间隔
 *
 * 【运行前准备】
 * 确保 Kafka 环境已启动（docker-compose up -d）
 */
@Slf4j
@SpringBootTest
@ActiveProfiles("test")
class RetryDlqTest {

    @Autowired
    private RetryProducer retryProducer;

    @Autowired
    private RetryConsumer retryConsumer;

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
        log.info("========================================");
        log.info("消费者就绪，开始测试...");
        log.info("========================================");
    }

    /**
     * 测试单条消息的重试和死信队列
     *
     * 【预期结果】
     * 1. 控制台看到 3 次重试日志
     * 2. 死信消费者收到消息
     */
    @Test
    void testSingleMessageRetry() throws InterruptedException {
        log.info("========== 测试单条消息重试 ==========");

        // 重置计数器
        retryConsumer.resetCounter();

        // 发送消息
        String messageId = retryProducer.send("测试重试消息");
        log.info("已发送消息，messageId: {}", messageId);

        // 等待消费和重试（3次重试 + 死信队列，约 5-10 秒）
        TimeUnit.SECONDS.sleep(10);

        log.info("========== 测试完成 ==========");
    }

    /**
     * 测试批量消息的重试和死信队列
     *
     * 【预期结果】
     * 1. 前 3 条消息失败，进入死信队列
     * 2. 第 4 条开始正常消费
     * 3. 可以在日志中观察到完整的重试过程
     */
    @Test
    void testBatchMessageRetry() throws InterruptedException {
        log.info("========== 测试批量消息重试 ==========");

        // 重置计数器
        retryConsumer.resetCounter();

        // 发送 5 条消息
        retryProducer.sendBatch(5);

        // 等待消费（每条失败消息 3 次重试，约 15-20 秒）
        TimeUnit.SECONDS.sleep(20);

        log.info("========== 测试完成 ==========");
        log.info("总消费消息数: {}", retryConsumer.getMessageCount());
    }

    /**
     * 测试模拟成功消费
     *
     * 说明：由于计数器已经超过了 3，这条消息应该能成功消费
     */
    @Test
    void testSuccessfulConsumption() throws InterruptedException {
        log.info("========== 测试成功消费 ==========");

        // 发送一条消息（假设计数器已经很高了）
        retryProducer.send("应该成功消费的消息");

        TimeUnit.SECONDS.sleep(3);

        log.info("========== 测试完成 ==========");
    }
}
