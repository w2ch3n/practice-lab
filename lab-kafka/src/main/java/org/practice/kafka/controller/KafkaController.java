package org.practice.kafka.controller;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.practice.kafka.dto.MessageDTO;
import org.practice.kafka.producer.KafkaProducer;
import org.springframework.web.bind.annotation.*;

/**
 * Kafka 测试接口
 *
 * 用于通过 HTTP 接口触发消息发送，方便测试
 */
@Slf4j
@RestController
@RequestMapping("/kafka")
@RequiredArgsConstructor
public class KafkaController {

    private final KafkaProducer kafkaProducer;

    /**
     * 发送消息（异步方式）
     *
     * 测试命令：
     * curl -X POST "http://localhost:8081/kafka/send?content=hello"
     */
    @PostMapping("/send")
    public String send(@RequestParam String content) {
        MessageDTO message = kafkaProducer.createTestMessage(content);
        kafkaProducer.sendAsync(message);
        return "消息已发送: " + message.getMessageId();
    }

    /**
     * 发送消息（同步方式）
     *
     * 测试命令：
     * curl -X POST "http://localhost:8081/kafka/send-sync?content=hello"
     */
    @PostMapping("/send-sync")
    public String sendSync(@RequestParam String content) {
        MessageDTO message = kafkaProducer.createTestMessage(content);
        kafkaProducer.sendSync(message);
        return "消息已同步发送: " + message.getMessageId();
    }
}
