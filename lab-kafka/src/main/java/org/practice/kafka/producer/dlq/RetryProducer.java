package org.practice.kafka.producer.dlq;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.practice.kafka.dto.MessageDTO;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;
import org.springframework.util.concurrent.ListenableFuture;

import java.time.LocalDateTime;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * 重试测试生产者 - 用于测试重试和死信队列
 *
 * 【职责】
 * 发送消息到 retry-demo-topic，用于触发 RetryConsumer 的消费逻辑
 *
 * 【测试流程】
 * 1. 调用 send() 发送消息
 * 2. 观察 RetryConsumer 的日志（重试过程）
 * 3. 观察 DeadLetterConsumer 的日志（死信队列接收）
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class RetryProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    /**
     * 重试测试 Topic
     */
    public static final String RETRY_TOPIC = "retry-demo-topic";

    /**
     * 发送测试消息
     *
     * @param content 消息内容
     * @return 消息 ID
     */
    public String send(String content) {
        MessageDTO message = MessageDTO.builder()
                .messageId(UUID.randomUUID().toString())
                .content(content)
                .source("retry-producer")
                .sendTime(LocalDateTime.now())
                .build();

        try {
            String messageJson = objectMapper.writeValueAsString(message);
            String key = message.getMessageId();
            ListenableFuture<SendResult<String, String>> future =
                    kafkaTemplate.send(RETRY_TOPIC, key, messageJson);

            future.addCallback(result -> {
                log.info("【重试生产者】消息已发送 topic={}, partition={}, key={}",
                        result.getRecordMetadata().topic(),
                        result.getRecordMetadata().partition(),
                        key);
            }, ex -> {
                log.error("【异步发送失败】messageId={}, error={}", key, ex.getMessage(), ex);
                // 生产环境建议：
                // 1. 写入本地重发表，由定时任务重试
                // 2. 发送告警通知
                // 3. 记录详细日志方便排查
            });

            return key;

        } catch (JsonProcessingException e) {
            log.error("【重试生产者】序列化失败", e);
            throw new RuntimeException("消息序列化失败", e);
        }
    }

    /**
     * 批量发送测试消息
     *
     * 用于测试多条消息的重试和死信队列行为
     *
     * @param count 消息数量
     */
    public void sendBatch(int count) {
        log.info("【重试生产者】开始批量发送 {} 条消息", count);
        for (int i = 0; i < count; i++) {
            send("批量测试消息-" + i);
        }
        log.info("【重试生产者】批量发送完成");
    }
}
