package org.practice.kafka.config;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.*;
import org.springframework.util.backoff.FixedBackOff;

/**
 * Kafka 死信队列（DLQ）配置类
 *
 * 【核心功能】
 * 1. 配置消费者重试机制
 * 2. 配置死信队列自动转发
 * 3. 定义异常分类策略
 *
 * 【适用场景】
 * - 生产环境必须配置！
 * - 防止消息消费失败后丢失
 * - 避免单条消息阻塞整个消费流程
 */
@Slf4j
@EnableKafka
@Configuration
public class KafkaDlqConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    // ========================================
    // 死信队列 Topic 定义
    // ========================================

    /**
     * 死信队列 Topic
     *
     * 命名规范：原Topic名 + .DLT 或 .DLQ
     *
     * 【为什么要自动创建？】
     * 避免 Topic 不存在导致的额外运维工作
     */
    @Bean
    public NewTopic retryTopic() {
        // Topic: retry-demo-topic（用于重试演示的主 Topic）
        return new NewTopic("retry-demo-topic", 3, (short) 3);
    }

    @Bean
    public NewTopic deadLetterTopic() {
        // Topic: retry-demo-topic.DLT（死信队列）
        // 分区数与原 Topic 保持一致
        return new NewTopic("retry-demo-topic.DLT", 3, (short) 3);
    }

    // ========================================
    // 消费者工厂（带重试和死信队列支持）
    // ========================================

    /**
     * 消费者工厂
     */
    @Bean
    public ConsumerFactory<String, String> dlqConsumerFactory() {
        java.util.Map<String, Object> config = new java.util.HashMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ConsumerConfig.GROUP_ID_CONFIG, "dlq-demo-group");
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return new DefaultKafkaConsumerFactory<>(config);
    }

    /**
     * 生产者工厂（用于死信队列转发）
     *
     * 【作用】
     * 当消息消费失败后，需要将消息发送到死信队列
     * 这个生产者工厂就是为了支持这个功能
     */
    @Bean
    public ProducerFactory<String, String> dlqProducerFactory() {
        java.util.Map<String, Object> config = new java.util.HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        return new DefaultKafkaProducerFactory<>(config);
    }

    @Bean
    public KafkaTemplate<String, String> dlqKafkaTemplate() {
        return new KafkaTemplate<>(dlqProducerFactory());
    }

    /**
     * 带死信队列支持的消费者容器工厂
     *
     * 【核心配置】
     * 1. 错误处理器：CommonErrorHandler
     * 2. 重试策略：决定重试次数和间隔
     * 3. 恢复策略：重试失败后发到死信队列
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> dlqKafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(dlqConsumerFactory());

        // ========================================
        // 【核心】配置错误处理器
        // ========================================
        factory.setCommonErrorHandler(errorHandler());

        // 并发消费者数量
        factory.setConcurrency(3);

        // 自动启动
        factory.setAutoStartup(true);

        return factory;
    }

    /**
     * 错误处理器 - 核心配置
     *
     * 【处理流程】
     * 1. 消费异常发生
     * 2. 根据异常类型判断是否重试
     * 3. 重试 N 次后仍失败，转发到死信队列
     *
     * 【关键参数】
     * - 重试次数：3 次
     * - 重试间隔：1 秒
     * - 死信队列 Topic：原Topic名.DLT
     */
    @Bean
    public CommonErrorHandler errorHandler() {
        // 【死信队列恢复器】
        // 消息重试失败后，自动转发到死信队列
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                dlqKafkaTemplate(),
                // 指定死信队列 Topic 命名规则：原Topic + ".DLT"
                (consumerRecord, exception) ->
                        new org.apache.kafka.common.TopicPartition(
                                consumerRecord.topic() + ".DLT",
                                consumerRecord.partition()
                        )
        );

        // 【重试策略】
        // FixedBackOff：固定间隔重试
        // 参数1：重试间隔（毫秒）
        // 参数2：重试次数
        FixedBackOff backOff = new FixedBackOff(1000L, 3L);

        // 【创建错误处理器】
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, backOff);

        // 【例外分类】
        // 某些异常不需要重试，直接进死信队列
        // 比如：反序列化异常，重试也没用
        errorHandler.addNotRetryableExceptions(
                org.springframework.kafka.support.serializer.DeserializationException.class,
                com.fasterxml.jackson.core.JsonProcessingException.class
        );

        // 【重试监听器】
        // 每次重试时打印日志，方便调试
        errorHandler.setRetryListeners((record, ex, deliveryAttempt) -> {
            log.warn("【消费重试】topic={}, key={}, attempt={}, error={}",
                    record.topic(),
                    record.key(),
                    deliveryAttempt,
                    ex.getMessage());
        });

        return errorHandler;
    }
}
