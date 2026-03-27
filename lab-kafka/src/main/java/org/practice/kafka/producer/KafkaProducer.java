package org.practice.kafka.producer;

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
 * Kafka 生产者 - 消息发送类
 *
 * 【核心职责】
 * 封装消息发送逻辑，提供可靠的消息投递能力
 *
 * 【生产环境注意事项】
 * 1. 所有消息必须可追溯（messageId + 日志）
 * 2. 发送失败要有重试或兜底机制
 * 3. 关键业务消息建议用异步回调处理结果
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class KafkaProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;  // JSON 序列化工具

    /**
     * Topic 名称常量
     *
     * 为什么定义常量？
     * 1. 避免 Topic 名拼写错误
     * 2. 方便统一管理和修改
     * 3. 代码中引用 Topic 名时有 IDE 提示
     */
    public static final String TOPIC_DEMO = "demo-topic";

    /**
     * 发送消息 - 同步方式（最可靠，但性能较低）
     *
     * 【何时用同步？】
     * - 消息必须成功发送才能继续后续逻辑
     * - 比如下单成功后发消息通知库存
     *
     * 【同步发送的问题】
     * - 会阻塞当前线程，等待 Broker 响应
     * - 如果 Broker 响应慢，会严重影响吞吐量
     */
    public void sendSync(MessageDTO message) {
        try {
            String messageJson = objectMapper.writeValueAsString(message);
            String key = message.getMessageId();  // 用 messageId 作为 key

            // 【KafkaTemplate.send() 返回 CompletableFuture】
            // 这是 Kafka 3.x 的设计，2.x 返回的是 ListenableFuture
            // .get() 会阻塞等待结果
            SendResult<String, String> result = kafkaTemplate.send(TOPIC_DEMO, key, messageJson).get();

            // 【SendResult 包含发送结果的元数据】
            // - recordMetadata：分区信息、offset 等
            // - producerRecord：发送的原始消息
            log.info("【同步发送成功】topic={}, partition={}, offset={}, key={}",
                    result.getRecordMetadata().topic(),
                    result.getRecordMetadata().partition(),
                    result.getRecordMetadata().offset(),
                    key);

        } catch (Exception e) {
            // 【异常处理：生产必须考虑】
            // 常见异常：
            // 1. SerializationException：序列化失败
            // 2. TimeoutException：Broker 无响应
            // 3. InterruptException：发送被中断
            log.error("【同步发送失败】messageId={}, error={}", message.getMessageId(), e.getMessage(), e);
            throw new RuntimeException("消息发送失败", e);
        }
    }

    /**
     * 发送消息 - 异步方式（推荐方式）
     *
     * 【为什么要用异步？】
     * - 发送消息不阻塞业务线程
     * - 通过回调处理成功/失败，吞吐量高
     * - 生产环境的最佳实践
     *
     * 【异步回调的作用】
     * - 成功：记录日志、更新状态
     * - 失败：重试、告警、持久化待重发
     */
    public void sendAsync(MessageDTO message) {
        try {
            String messageJson = objectMapper.writeValueAsString(message);
            String key = message.getMessageId();

            // 【异步发送：不等待结果，通过回调处理】
            ListenableFuture<SendResult<String, String>> future = kafkaTemplate.send(TOPIC_DEMO, key, messageJson);
            future.addCallback(result -> {
                log.info("【异步发送成功】topic={}, partition={}, offset={}, key={}",
                        result.getRecordMetadata().topic(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset(),
                        key);
            }, ex -> {
                log.error("【异步发送失败】messageId={}, error={}", key, ex.getMessage(), ex);
                // 生产环境建议：
                // 1. 写入本地重发表，由定时任务重试
                // 2. 发送告警通知
                // 3. 记录详细日志方便排查
            });

            log.debug("【异步发送已提交】messageId={}", key);

        } catch (JsonProcessingException e) {
            log.error("【序列化失败】message={}", message, e);
            throw new RuntimeException("消息序列化失败", e);
        }
    }

    /**
     * 发送消息 - Fire and Forget（发后即忘）
     *
     * 【什么样的场景可以用？】
     * - 日志收集、指标上报等允许丢失的场景
     * - 非关键业务通知
     *
     * 【为什么要有这个方法？】
     * - 性能最高：不等待结果，不处理回调
     * - 代码最简单：一行搞定
     *
     * 【缺点】
     * - 可能丢消息且无法感知
     * - 不符合生产可靠性要求
     */
    public void sendFireAndForget(MessageDTO message) {
        try {
            String messageJson = objectMapper.writeValueAsString(message);
            kafkaTemplate.send(TOPIC_DEMO, message.getMessageId(), messageJson);
            log.debug("【Fire and Forget 发送】messageId={}", message.getMessageId());
        } catch (JsonProcessingException e) {
            log.error("【序列化失败】message={}", message, e);
        }
    }

    /**
     * 创建测试消息
     */
    public MessageDTO createTestMessage(String content) {
        return MessageDTO.builder()
                .messageId(UUID.randomUUID().toString())
                .content(content)
                .source("lab-kafka")
                .sendTime(LocalDateTime.now())
                .build();
    }
}
