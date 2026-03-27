package org.practice.kafka;

import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.practice.kafka.dto.MessageDTO;
import org.practice.kafka.producer.KafkaProducer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.test.context.ActiveProfiles;

import java.time.LocalDateTime;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Kafka 集成测试
 *
 * 【测试说明】
 * 1. 使用内嵌 Kafka 进行测试，不依赖外部环境
 * 2. 可以直接在 IDEA 中右键运行
 *
 * 【运行前提】
 * - 确保已执行 docker-compose up -d 启动 Kafka
 * - 或使用 @EmbeddedKafka 注解（需要禁用自动消费）
 */
@Slf4j
@SpringBootTest
@ActiveProfiles("test")
class KafkaIntegrationTest {

    @Autowired
    private KafkaProducer kafkaProducer;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private KafkaListenerEndpointRegistry registry;

    /**
     * 每个测试前等待消费者就绪
     */
    @BeforeEach
    void setUp() {
        // 等待消费者容器启动
        for (MessageListenerContainer container : registry.getListenerContainers()) {
            while (!container.isRunning()) {
                try {
                    Thread.sleep(100);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }
        log.info("【消费者就绪】开始测试...");
    }

    /**
     * 测试同步发送
     *
     * 【预期结果】
     * 1. 控制台打印发送成功日志
     * 2. 消费者收到消息并处理
     */
    @Test
    void testSyncSend() throws InterruptedException {
        MessageDTO message = createMessage("同步发送测试消息");

        log.info("========== 开始测试同步发送 ==========");

        // 同步发送
        kafkaProducer.sendSync(message);

        // 等待消费者处理
        TimeUnit.SECONDS.sleep(2);

        log.info("========== 同步发送测试完成 ==========");
    }

    /**
     * 测试异步发送
     *
     * 【预期结果】
     * 1. 发送方法立即返回
     * 2. 异步回调打印发送结果
     * 3. 消费者收到消息并处理
     */
    @Test
    void testAsyncSend() throws InterruptedException {
        MessageDTO message = createMessage("异步发送测试消息");

        log.info("========== 开始测试异步发送 ==========");

        // 异步发送
        kafkaProducer.sendAsync(message);

        // 等待异步结果和消费者处理
        TimeUnit.SECONDS.sleep(3);

        log.info("========== 异步发送测试完成 ==========");
    }

    /**
     * 测试批量发送
     *
     * 【预期结果】
     * 多条消息被发送和消费，展示 Kafka 的批量处理能力
     */
    @Test
    void testBatchSend() throws InterruptedException {
        log.info("========== 开始测试批量发送 ==========");

        int messageCount = 10;
        for (int i = 0; i < messageCount; i++) {
            MessageDTO message = createMessage("批量消息-" + i);
            kafkaProducer.sendAsync(message);
        }

        // 等待所有消息被消费
        TimeUnit.SECONDS.sleep(5);

        log.info("========== 批量发送测试完成：发送 {} 条消息 ==========", messageCount);
    }

    /**
     * 测试消息 Key 的作用
     *
     * 【预期结果】
     * 相同 Key 的消息会被发送到同一个分区，保证顺序性
     */
    @Test
    void testMessageKey() throws InterruptedException {
        log.info("========== 开始测试消息 Key ==========");

        String sameKey = "order-12345";

        // 发送相同 Key 的消息
        for (int i = 0; i < 5; i++) {
            MessageDTO message = MessageDTO.builder()
                    .messageId(UUID.randomUUID().toString())
                    .content("订单消息-" + i)
                    .source("order-service")
                    .sendTime(LocalDateTime.now())
                    .build();
            kafkaTemplate.send(KafkaProducer.TOPIC_DEMO, sameKey, toJson(message));
        }

        TimeUnit.SECONDS.sleep(3);

        log.info("========== 消息 Key 测试完成 ==========");
    }

    /**
     * 创建测试消息
     */
    private MessageDTO createMessage(String content) {
        return MessageDTO.builder()
                .messageId(UUID.randomUUID().toString())
                .content(content)
                .source("test-case")
                .sendTime(LocalDateTime.now())
                .build();
    }

    /**
     * 简单的 JSON 转换（测试用）
     */
    private String toJson(MessageDTO message) {
        return String.format(
                "{\"messageId\":\"%s\",\"content\":\"%s\",\"source\":\"%s\",\"sendTime\":\"%s\"}",
                message.getMessageId(),
                message.getContent(),
                message.getSource(),
                message.getSendTime()
        );
    }
}
