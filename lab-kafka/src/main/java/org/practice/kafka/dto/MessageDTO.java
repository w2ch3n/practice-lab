package org.practice.kafka.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

/**
 * 消息传输对象
 *
 * 为什么需要 DTO？
 * 1. 解耦：消息格式和内部业务对象分离
 * 2. 兼容：DTO 可以做版本控制，方便消息格式升级
 * 3. 安全：避免敏感字段意外暴露到消息中
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class MessageDTO {

    /**
     * 消息唯一标识
     * 用途：幂等去重、日志追踪
     */
    private String messageId;

    /**
     * 消息内容
     */
    private String content;

    /**
     * 消息来源
     */
    private String source;

    /**
     * 发送时间
     */
    private LocalDateTime sendTime;
}
