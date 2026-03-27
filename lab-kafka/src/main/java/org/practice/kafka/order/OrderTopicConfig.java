package org.practice.kafka.order;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * 订单 Topic 配置
 */
@Configuration
public class OrderTopicConfig {

    /**
     * 订单事件 Topic
     *
     * 【顺序消息关键配置】
     * - partitions: 3 个分区
     * - replicas: 3 个副本（集群环境）
     *
     * 【注意】
     * 分区数应该根据订单量规划
     * 分区数一旦确定，不建议频繁修改
     */
    @Bean
    public NewTopic orderEventsTopic() {
        return TopicBuilder.name("order-events")
                .partitions(3)
                .replicas(3)  // 集群环境使用 3 副本
                // 单机环境改为 .replicas(1)
                .config("min.insync.replicas", "2")  // 集群环境
                .build();
    }
}
