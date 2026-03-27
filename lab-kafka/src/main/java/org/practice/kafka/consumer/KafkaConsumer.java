package org.practice.kafka.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.practice.kafka.dto.MessageDTO;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Kafka 消费者 - 消息接收类
 *
 * 【核心职责】
 * 消费 Kafka 消息并执行业务逻辑
 *
 * 【生产环境注意事项】
 * 1. 消费逻辑要幂等（同一消息多次消费结果一致）
 * 2. 异常处理要完善，避免消费积压
 * 3. 监控消费 Lag（积压量）
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class KafkaConsumer {

    private final ObjectMapper objectMapper;

    /**
     * 消费消息 - 手动提交位移模式
     *
     * 【为什么用手动提交？】
     * 自动提交的问题：
     * 1. 消息拉取后，offset 就自动提交了
     * 2. 如果业务处理失败，offset 不会回滚
     * 3. 导致消息"被消费了但实际没处理成功"
     *
     * 手动提交的优势：
     * 1. 业务处理成功后才提交 offset
     * 2. 处理失败不提交，下次重新消费
     * 3. 可控的消费进度管理
     *
     * 【@KafkaListener 核心属性】
     * - topics：监听的 Topic，支持数组
     * - groupId：消费者组，同类消息一起消费
     * - containerFactory：自定义容器工厂（高级用法）
     */
    @KafkaListener(
            topics = "demo-topic",
            groupId = "lab-kafka-consumer-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consume(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        // 【ConsumerRecord 包含完整的消息信息】
        // - topic：来自哪个 Topic
        // - partition：来自哪个分区
        // - offset：消息的位移
        // - key：消息 key
        // - value：消息体
        // - timestamp：消息时间戳

        log.info("【收到消息】topic={}, partition={}, offset={}, key={}",
                record.topic(), record.partition(), record.offset(), record.key());

        try {
            // 【反序列化消息体】
            String messageJson = record.value();
            MessageDTO message = objectMapper.readValue(messageJson, MessageDTO.class);

            // ========================================
            // 【核心：执行业务逻辑】
            // ========================================
            doBusiness(message);

            // ========================================
            // 【关键：业务成功后，手动提交位移】
            // ========================================
            // acknowledgment.acknowledge() 告诉 Kafka：这条消息处理完了
            // 如果不调用，下次重启消费者会重新消费这条消息
            acknowledgment.acknowledge();

            log.info("【消费成功】messageId={}", message.getMessageId());

        } catch (Exception e) {
            // 【异常处理策略】
            // 1. 记录详细日志
            // 2. 发送告警
            // 3. 决定是否重试或跳过
            //
            // 注意：这里没有 acknowledge()，消息会被重新消费
            // 生产环境建议：
            // - 重试几次后仍失败，发到死信队列（DLQ）
            // - 避免"毒丸消息"阻塞整个 Topic
            log.error("【消费失败】topic={}, offset={}, error={}",
                    record.topic(), record.offset(), e.getMessage(), e);

            // 【决策：要不要跳过这条消息？】
            // 如果是数据格式问题，重试也没用，可以跳过
            // 如果是临时问题（如下游服务不可用），应该重试
            if (isPoisonPill(e)) {
                // 跳过毒丸消息
                acknowledgment.acknowledge();
                log.warn("【跳过毒丸消息】offset={}", record.offset());
            }
            // 否则不提交，让消息重新被消费
        }
    }

    /**
     * 模拟业务处理
     */
    private void doBusiness(MessageDTO message) {
        // 这里是你的业务逻辑
        log.info("【处理业务】messageId={}, content={}, source={}, time={}",
                message.getMessageId(),
                message.getContent(),
                message.getSource(),
                message.getSendTime());

        // 模拟业务处理
        // 比如写入数据库、调用其他服务等

        // 【思考：幂等性如何保证？】
        // 如果消息被重复消费，业务要能正确处理
        // 方案1：用 messageId 做数据库唯一索引
        // 方案2：Redis 存 messageId，处理前检查
        // 方案3：业务层面支持重复处理（如：update set status=1 where status=0）
    }

    /**
     * 判断是否是毒丸消息（无法处理的消息）
     *
     * 毒丸消息的特征：
     * 1. 格式错误，反序列化失败
     * 2. 数据不完整，无法执行业务
     * 3. 业务校验失败
     */
    private boolean isPoisonPill(Exception e) {
        // 反序列化异常通常是数据格式问题，重试也没用
        return e instanceof com.fasterxml.jackson.core.JsonProcessingException;
    }

    /**
     * 批量消费示例（配置文件需设置 spring.kafka.listener.type=batch）
     *
     * 【什么时候用批量消费？】
     * - 消息处理简单，可以批量处理
     * - 需要高吞吐量的场景
     * - 批量写入数据库等
     */
    // @KafkaListener(topics = "demo-topic", groupId = "batch-consumer-group")
    // public void consumeBatch(List<ConsumerRecord<String, String>> records, Acknowledgment ack) {
    //     log.info("【批量消费】count={}", records.size());
    //
    //     // 批量处理
    //     for (ConsumerRecord<String, String> record : records) {
    //         // 处理每条消息
    //     }
    //
    //     // 批量提交
    //     ack.acknowledge();
    // }
}
