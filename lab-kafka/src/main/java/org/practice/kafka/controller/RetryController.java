package org.practice.kafka.controller;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.practice.kafka.consumer.dlq.RetryConsumer;
import org.practice.kafka.producer.dlq.RetryProducer;
import org.springframework.web.bind.annotation.*;

/**
 * 重试和死信队列测试接口
 *
 * 用于通过 HTTP 触发测试场景
 */
@Slf4j
@RestController
@RequestMapping("/kafka/retry")
@RequiredArgsConstructor
public class RetryController {

    private final RetryProducer retryProducer;
    private final RetryConsumer retryConsumer;

    /**
     * 发送单条测试消息
     *
     * 测试命令：
     * curl -X POST "http://localhost:8081/kafka/retry/send?content=test"
     */
    @PostMapping("/send")
    public String send(@RequestParam String content) {
        String messageId = retryProducer.send(content);
        return "消息已发送到重试测试 Topic，messageId: " + messageId;
    }

    /**
     * 批量发送测试消息
     *
     * 测试命令：
     * curl -X POST "http://localhost:8081/kafka/retry/send-batch?count=5"
     */
    @PostMapping("/send-batch")
    public String sendBatch(@RequestParam(defaultValue = "5") int count) {
        retryProducer.sendBatch(count);
        return "已发送 " + count + " 条消息到重试测试 Topic";
    }

    /**
     * 查看消费统计
     *
     * 测试命令：
     * curl -X GET "http://localhost:8081/kafka/retry/stats"
     */
    @GetMapping("/stats")
    public String stats() {
        return "已消费消息数: " + retryConsumer.getMessageCount();
    }
}
