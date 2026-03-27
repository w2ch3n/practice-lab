package org.practice.kafka.order;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.practice.kafka.order.OrderMessage.OrderStatus;
import org.springframework.web.bind.annotation.*;

import java.util.List;

/**
 * 订单顺序消息测试接口
 */
@Slf4j
@RestController
@RequestMapping("/kafka/order")
@RequiredArgsConstructor
public class OrderController {

    private final OrderProducer orderProducer;
    private final OrderConsumer orderConsumer;

    /**
     * 发送单个订单的完整生命周期
     *
     * 测试命令：
     * curl -X POST "http://localhost:8081/kafka/order/send?orderId=1001"
     */
    @PostMapping("/send")
    public String sendOrderLifecycle(@RequestParam Long orderId) {
        orderProducer.sendOrderLifecycle(orderId);
        return String.format("订单 %d 的生命周期消息已发送", orderId);
    }

    /**
     * 发送打乱顺序的事件（演示乱序场景）
     *
     * 测试命令：
     * curl -X POST "http://localhost:8081/kafka/order/send-scrambled?orderId=1002"
     */
    @PostMapping("/send-scrambled")
    public String sendScrambledEvents(@RequestParam Long orderId) {
        orderProducer.sendScrambledEvents(orderId);
        return String.format("订单 %d 的打乱事件已发送（观察消费者是否能正确处理）", orderId);
    }

    /**
     * 并发发送多个订单
     *
     * 测试命令：
     * curl -X POST "http://localhost:8081/kafka/order/send-batch?orderIds=2001,2002,2003"
     */
    @PostMapping("/send-batch")
    public String sendMultipleOrders(@RequestParam List<Long> orderIds) throws InterruptedException {
        orderProducer.sendMultipleOrdersConcurrently(orderIds);
        return String.format("已并发发送 %d 个订单的消息", orderIds.size());
    }

    /**
     * 查询订单当前状态
     *
     * 测试命令：
     * curl -X GET "http://localhost:8081/kafka/order/status?orderId=1001"
     */
    @GetMapping("/status")
    public String getOrderStatus(@RequestParam Long orderId) {
        OrderStatus status = orderConsumer.getOrderStatus(orderId);
        if (status == null) {
            return String.format("订单 %d 尚未收到消息", orderId);
        }
        return String.format("订单 %d 当前状态: %s (%s)",
                orderId, status, status.getDescription());
    }

    /**
     * 查看消费统计
     *
     * 测试命令：
     * curl -X GET "http://localhost:8081/kafka/order/stats"
     */
    @GetMapping("/stats")
    public String getStats() {
        return String.format("已处理消息数: %d", orderConsumer.getProcessedCount());
    }

    /**
     * 重置状态（用于重新测试）
     *
     * 测试命令：
     * curl -X POST "http://localhost:8081/kafka/order/reset"
     */
    @PostMapping("/reset")
    public String reset() {
        orderConsumer.reset();
        return "状态已重置";
    }
}
