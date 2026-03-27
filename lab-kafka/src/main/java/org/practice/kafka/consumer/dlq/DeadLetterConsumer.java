package org.practice.kafka.consumer.dlq;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * 死信队列消费者 - 接收所有处理失败的消息
 *
 * 【职责】
 * 1. 接收从 retry-demo-topic 转发过来的失败消息
 * 2. 记录日志，方便排查问题
 * 3. 在实际生产中，这里应该：
 *    - 发送告警通知
 *    - 持久化到数据库
 *    - 提供人工处理界面
 *
 * 【注意】
 * 死信队列消费者的 containerFactory 使用默认的即可
 * 因为死信消息不需要再次重试
 */
@Slf4j
@Component
public class DeadLetterConsumer {

    private static final String CONSUMER_ID = "DLT-CONSUMER-01";

    /**
     * 消费死信消息
     *
     * 【Topic 命名规则】
     * 原Topic: retry-demo-topic
     * 死信Topic: retry-demo-topic.DLT
     *
     * 【消息来源】
     * 当 RetryConsumer 消费失败且重试 3 次后
     * 由 DeadLetterPublishingRecoverer 自动转发到这里
     */
    @KafkaListener(
            topics = "retry-demo-topic.DLT",
            groupId = "dlq-dead-letter-group"
    )
    public void consumeDeadLetter(ConsumerRecord<String, String> record) {
        log.error("========================================");
        log.error("【{}】收到死信消息！", CONSUMER_ID);
        log.error("原 Topic: {}", record.topic().replace(".DLT", ""));
        log.error("原 Partition: {}", record.partition());
        log.error("原 Offset: {}", record.offset());
        log.error("消息 Key: {}", record.key());
        log.error("消息内容: {}", record.value());
        log.error("========================================");

        // ========================================
        // 实际生产环境的处理方式
        // ========================================

        // 1. 发送告警（示例）
        sendAlert(record);

        // 2. 持久化到数据库（示例）
        saveToDatabase(record);

        // 3. 提供补偿机制（可选）
        // 可以将消息写入重试表，后续人工或程序重新投递
    }

    /**
     * 发送告警通知
     *
     * 实际生产中的告警方式：
     * - 钉钉/企业微信机器人
     * - 短信/邮件通知
     * - 监控平台（Prometheus + Grafana）
     */
    private void sendAlert(ConsumerRecord<String, String> record) {
        // 模拟发送告警
        log.warn("【告警】死信队列收到消息，请人工介入！topic={}, key={}",
                record.topic(), record.key());
    }

    /**
     * 持久化到数据库
     *
     * 为什么需要持久化？
     * 1. 避免 Kafka 消息被消费后无法追溯
     * 2. 支持后续的人工处理和补偿
     * 3. 便于统计和分析
     */
    private void saveToDatabase(ConsumerRecord<String, String> record) {
        // 模拟数据库保存
        log.info("【持久化】将死信消息保存到数据库，便于后续处理");

        // 实际 SQL 示例：
        // INSERT INTO dead_letter_queue
        // (original_topic, partition_num, offset_num, message_key, message_value, created_at)
        // VALUES (?, ?, ?, ?, ?, NOW())
    }
}
