package org.practice.kafka.consumer.dlq;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.practice.kafka.dto.MessageDTO;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * 重试消费者 - 演示重试机制和死信队列
 *
 * 【学习目标】
 * 1. 理解消息重试机制
 * 2. 观察重试次数和间隔
 * 3. 验证死信队列转发
 *
 * 【如何测试】
 * 1. 调用 RetryProducer 发送消息
 * 2. 观察控制台日志中的重试过程
 * 3. 查看死信队列中是否收到失败消息
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class RetryConsumer {

    private final ObjectMapper objectMapper;

    /**
     * 消息计数器 - 用于模拟消费失败
     *
     * 目的：让前几条消息失败，验证重试机制
     */
    private final AtomicInteger messageCount = new AtomicInteger(0);

    /**
     * 消费者 ID - 用于区分不同实例
     */
    private static final String CONSUMER_ID = "RETRY-CONSUMER-01";

    /**
     * 消费消息 - 带重试和死信队列支持
     *
     * 【关键配置】
     * containerFactory = "dlqKafkaListenerContainerFactory"
     * 这个名称对应 KafkaDlqConfig 中定义的工厂
     *
     * 【注意】
     * 这里不需要 Acknowledgment 参数！
     * 因为错误处理器会自动处理位移提交
     */
    @KafkaListener(
            topics = "retry-demo-topic",
            groupId = "dlq-demo-group",
            containerFactory = "dlqKafkaListenerContainerFactory"
    )
    public void consume(ConsumerRecord<String, String> record) {
        int msgNum = messageCount.incrementAndGet();

        log.info("【{}】收到消息，第 {} 条，partition={}, offset={}",
                CONSUMER_ID, msgNum, record.partition(), record.offset());

        try {
            // ========================================
            // 解析消息
            // ========================================
            String messageJson = record.value();
            MessageDTO message = objectMapper.readValue(messageJson, MessageDTO.class);

            // ========================================
            // 模拟消费失败场景
            // ========================================
            simulateFailure(message, msgNum);

            // ========================================
            // 业务处理成功
            // ========================================
            log.info("【{}】消费成功！messageId={}, content={}",
                    CONSUMER_ID, message.getMessageId(), message.getContent());

        } catch (Exception e) {
            // 【关键】抛出异常触发重试机制
            // 错误处理器会捕获这个异常并决定是否重试
            log.error("【{}】消费失败！准备重试... error={}",
                    CONSUMER_ID, e.getMessage());
            throw new RuntimeException("模拟消费失败，触发重试", e);
        }
    }

    /**
     * 模拟消费失败场景
     *
     * 【场景设计】
     * - 前 4 条消息：全部失败（触发重试 → 死信队列）
     * - 第 5 条开始：正常消费
     *
     * 这样设计可以让你观察到：
     * 1. 重试过程（日志会显示重试次数）
     * 2. 死信队列转发（重试 3 次后消息进入死信队列）
     * 3. 后续消息正常消费
     */
    private void simulateFailure(MessageDTO message, int msgNum) {
        // 模拟业务异常：前 4 条消息一定失败
        if (msgNum <= 4) {
            log.warn("【{}】模拟消费失败！第 {} 条消息将触发重试和死信队列",
                    CONSUMER_ID, msgNum);
            throw new RuntimeException("模拟业务异常：第 " + msgNum + " 条消息处理失败");
        }

        // 模拟偶尔失败（20% 概率）
        // 取消下面的注释可以让某些消息随机失败
        // if (Math.random() < 0.2) {
        //     throw new RuntimeException("模拟随机失败");
        // }

        // 正常业务逻辑模拟
        log.debug("【{}】处理业务：{}", CONSUMER_ID, message.getContent());
    }

    /**
     * 重置计数器（用于测试）
     */
    public void resetCounter() {
        messageCount.set(0);
        log.info("【{}】计数器已重置", CONSUMER_ID);
    }

    /**
     * 获取当前计数
     */
    public int getMessageCount() {
        return messageCount.get();
    }
}
