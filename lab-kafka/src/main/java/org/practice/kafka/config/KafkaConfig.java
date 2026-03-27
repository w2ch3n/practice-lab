package org.practice.kafka.config;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka 配置类
 *
 * 【为什么要手动配置？】
 * Spring Boot 的自动配置已经足够简单，但手动配置可以：
 * 1. 精确控制每个参数
 * 2. 自定义消费者容器工厂（处理批量消费、手动提交等）
 * 3. 多 Kafka 集群支持
 *
 * 【适用场景】
 * - 需要自定义消费者行为
 * - 需要连接多个 Kafka 集群
 * - 需要高级特性（如事务、批量消费）
 */
@EnableKafka
@Configuration
public class KafkaConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    // ========================================
    // 生产者配置
    // ========================================

    /**
     * 生产者配置 Map
     *
     * 【配置要点】
     * 1. 序列化器必须和消息类型匹配
     * 2. acks 和 retries 影响可靠性
     * 3. batch-size 和 linger.ms 影响吞吐量
     */
    @Bean
    public ProducerFactory<String, String> producerFactory() {
        Map<String, Object> config = new HashMap<>();

        // Kafka 集群地址
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        // Key 序列化器
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        // Value 序列化器
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        // 消息可靠性：all = Leader + 所有 ISR 副本都确认
        config.put(ProducerConfig.ACKS_CONFIG, "all");

        // 重试次数
        config.put(ProducerConfig.RETRIES_CONFIG, 3);

        // 单连接最大未确认请求数
        config.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);

        // 开启幂等性（防止重复消息）
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        // 批量发送大小
        config.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);

        // 批量等待时间（0 = 有消息就发）
        config.put(ProducerConfig.LINGER_MS_CONFIG, 0);

        // 发送缓冲区大小
        config.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 33554432);

        return new DefaultKafkaProducerFactory<>(config);
    }

    /**
     * KafkaTemplate - 发送消息的模板类
     *
     * 【常用方法】
     * - send(topic, data)
     * - send(topic, key, data)
     * - send(topic, partition, key, data)
     */
    @Bean
    public KafkaTemplate<String, String> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }

    // ========================================
    // 消费者配置
    // ========================================

    /**
     * 消费者配置 Map
     *
     * 【重要参数】
     * - group.id：必填！决定了消息分发给哪个消费者组
     * - enable.auto.commit：关闭自动提交，防止丢消息
     * - auto.offset.reset：无位移时的策略
     */
    @Bean
    public ConsumerFactory<String, String> consumerFactory() {
        Map<String, Object> config = new HashMap<>();

        // Kafka 集群地址
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        // 消费者组 ID
        config.put(ConsumerConfig.GROUP_ID_CONFIG, "lab-kafka-consumer-group");

        // Key 反序列化器
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        // Value 反序列化器
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        // 关闭自动提交位移（手动提交更可靠）
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        // 无位移时从头开始消费
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        // 单次 poll 最大消息数
        config.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);

        // 两次 poll 的最大间隔（超过这个时间会触发 rebalance）
        config.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300000);

        return new DefaultKafkaConsumerFactory<>(config);
    }

    /**
     * Kafka 监听器容器工厂
     *
     * 【作用】
     * 为 @KafkaListener 注解的方法创建消息监听容器
     *
     * 【关键配置】
     * - ackMode：位移提交模式
     * - batch：是否批量消费
     * - concurrency：并发消费者数量
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();

        // 设置消费者工厂
        factory.setConsumerFactory(consumerFactory());

        // 【关键：设置手动提交模式】
        // MANUAL：手动提交，需要在代码中调用 acknowledgment.acknowledge()
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);

        // 并发消费者数量（每个实例的线程数）
        factory.setConcurrency(3);

        // 自动启动
        factory.setAutoStartup(true);

        return factory;
    }
}
