# Kafka 从入门到实战 - 教学大纲

## 第一阶段：基础概念篇

### 1. Kafka 是什么？
- 消息队列的作用与场景
- Kafka 的核心定位：分布式流处理平台
- Kafka vs RabbitMQ vs RocketMQ 对比

### 2. Kafka 核心概念
- **Broker**：Kafka 服务器节点
- **Topic**：消息的逻辑分类（类似数据库表）
- **Partition**：分区的意义（并行消费、数据分片）
- **Replica**：副本机制（高可用保障）
- **Consumer Group**：消费者组（实现单播/广播的关键）
- **Offset**：消息位移（消费进度的记录）

### 3. Kafka 架构图解

```mermaid
flowchart LR
    P[Producer] --> B[Broker]
    B --> C[Consumer]
```

- Zookeeper 的作用（Kafka 2.8+ 已支持去 Zookeeper 模式）

---

## 第二阶段：生产者核心篇

### 1. 消息发送流程（表层视角）

```
序列化 → 分区选择 → 批量攒批 → 网络发送
```

### 2. 生产者底层架构（面试必问）

#### 2.1 双线程模型（极其重要）

Kafka 生产者在工作时，内部有两个独立的线程协同运作：

```mermaid
flowchart TB
    subgraph MainThread["主线程（Main Thread）"]
        A["kafkaTemplate.send()"] --> B["拦截器 Interceptor"]
        B --> C["序列化器 Serializer"]
        C --> D["分区器 Partitioner"]
        D --> E["RecordAccumulator<br/>消息累加器/消息池"]
    end

    subgraph Accumulator["RecordAccumulator"]
        E --> F["Deque P0<br/>[Batch][Batch]"]
        E --> G["Deque P1<br/>[Batch][Batch]"]
        E --> H["..."]
        F --> I["BufferPool<br/>内存池 32MB"]
        G --> I
    end

    subgraph SenderThread["Sender 线程（后台守护线程）"]
        J["1. 检测：Batch满了？或等待时间到了？"] --> K["2. 从RecordAccumulator抽取Batch"]
        K --> L["3. 转换为网络请求 ClientRequest"]
        L --> M["4. 发送到 Broker<br/>NetworkClient + Selector"]
    end

    I -.->|"主线程到此返回，不阻塞"| J
```

**主线程职责：**
- 你调用的 `kafkaTemplate.send()` 就在主线程运行
- 消息经过拦截器、序列化器、分区器后，**不直接发网络**
- 而是塞进内存中的 **RecordAccumulator（消息累加器）**
- RecordAccumulator 为每个 Partition 维护一个 **Deque（双端队列）**
- 消息被封装成 **ProducerBatch** 追加到对应 Deque 中

**Sender 线程职责：**
- 专门负责网络 I/O 的**后台守护线程**
- 当 Batch 满了（`batch.size`）或等待超时（`linger.ms`），被唤醒
- 从 RecordAccumulator 抽取 Batch，转换为网络请求发送给 Broker

**一句话总结：**
> 主线程只负责把数据放进内存池就立即返回，Sender 线程在后台异步打包发送。这就是 Kafka 吞吐量极高的客户端奥秘！

#### 2.2 BufferPool 内存池（亮点设计）

```mermaid
flowchart TB
    subgraph Problem["为什么需要内存池？"]
        A["如果每条消息都新建 Batch，用完就丢弃"]
        A --> B["JVM 频繁 GC"]
        B --> C["Stop The World"]
        C --> D["吞吐量暴跌"]
    end

    subgraph Solution["内存池设计"]
        E["固定大小 buffer.memory 默认 32MB"]
        F["借用：Producer Batch 需要内存时从池中申请"]
        G["归还：Batch 发送完成后，内存归还池中复用"]
        E --> F --> G
    end

    Problem --> Solution

    H["极致优化！避免频繁对象创建销毁！"]
```

---

### 3. 核心参数详解

| 参数 | 默认值 | 说明 |
|------|--------|------|
| acks | all | 消息可靠性保证级别 |
| retries | 2147483647 | 重试次数 |
| batch.size | 16384 | 批量发送大小（16KB） |
| linger.ms | 0 | 批量等待时间（毫秒） |
| buffer.memory | 33554432 | 发送缓冲区大小（32MB） |
| max.in.flight.requests.per.connection | 5 | 未确认请求数 |
| enable.idempotence | false | 幂等性开关 |

**参数联动理解：**

```mermaid
flowchart TB
    A["buffer.memory 32MB<br/>控制 RecordAccumulator 总大小"]
    A --> B["batch.size 16KB<br/>每个 Batch 的最大大小"]
    B --> C["Batch 满 → Sender 线程立即发送"]
    B --> D["linger.ms 0ms<br/>Batch 未满时的最大等待时间"]
    D --> E["超时 → Sender 线程强制发送<br/>即使 Batch 未满"]
```

### 3. 核心参数详解

| 参数 | 默认值 | 说明 |
|------|--------|------|
| acks | all | 消息可靠性保证级别 |
| retries | 2147483647 | 重试次数 |
| batch.size | 16384 | 批量发送大小（16KB） |
| linger.ms | 0 | 批量等待时间（毫秒） |
| buffer.memory | 33554432 | 发送缓冲区大小（32MB） |
| max.in.flight.requests.per.connection | 5 | 未确认请求数 |
| enable.idempotence | false | 幂等性开关 |

### 4. 三种发送方式
- 发后即忘（Fire and Forget）
- 同步发送（sync）
- 异步发送（async + Callback）

### 5. 消息可靠性保障
- acks=0/1/all 的区别
- 幂等性生产者
- 事务消息

---

## 第三阶段：消费者核心篇

### 1. 消费模型
- 拉取模式（Pull）的设计原因
- 消费者组重平衡（Rebalance）

### 2. 重平衡（Rebalance）深入解析

#### 2.1 什么是 Rebalance？

Rebalance 是消费者组内**重新分配分区**的过程。当消费者组成员发生变化时，需要重新决定"谁来消费哪些分区"。

```mermaid
flowchart TB
    subgraph Before["Rebalance 前（3 个消费者）"]
        A1["Consumer-A: P0, P1"]
        A2["Consumer-B: P2, P3"]
        A3["Consumer-C: P4, P5"]
    end

    Before -->|"Consumer-B 宕机！"| After

    subgraph After["Rebalance 后（2 个消费者）"]
        B1["Consumer-A: P0, P1, P2"]
        B2["Consumer-C: P3, P4, P5"]
    end
```

#### 2.2 Rebalance 触发时机

| 触发条件 | 说明 |
|---------|------|
| 消费者组成员变化 | 新消费者加入、消费者宕机、消费者主动离开 |
| 订阅 Topic 数量变化 | 新增或取消订阅 Topic |
| 订阅 Topic 分区数变化 | Topic 分区扩容 |

#### 2.3 Rebalance 的致命影响（Stop The World）

```mermaid
flowchart TB
    A["Rebalance 触发"] --> B["所有消费者停止工作！<br/>交出所有分区归属权<br/>等待重新分配"]
    B --> C["停顿时间：几秒 ~ 几十秒<br/>集群越大越长"]
    C --> D["重新分配完成<br/>消费者恢复工作"]
    D --> E["后果：消息严重积压！"]

%%    style B fill:#ffcccc
%%    style E fill:#ff6666,color:#fff
```

#### 2.4 高阶解法：协作粘性分配（CooperativeStickyAssignor）

从 **Kafka 2.4** 开始，引入了 **CooperativeStickyAssignor**（协作粘性分配策略）：

```mermaid
flowchart LR
    subgraph Traditional["传统策略（全量重新分配）"]
        T1["所有消费者交出【全部分区】"]
        T2["重新分配"]
        T3["业务停顿严重"]
        T1 --> T2 --> T3
    end

    subgraph Cooperative["协作粘性策略（增量分配）"]
        C1["消费者只交出【需要易主的分区】"]
        C2["保留其他分区继续消费"]
        C3["业务停顿极小！"]
        C1 --> C2 --> C3
    end

    Traditional -.->|"对比"| Cooperative

%%    style T3 fill:#ffcccc
%%    style C3 fill:#ccffcc
```

**示例：Consumer-B 宕机时**

```mermaid
flowchart LR
    subgraph Before
        A["Consumer-A: P0, P1"]
        B["Consumer-B: P2, P3<br/>宕机！"]
        C["Consumer-C: P4, P5"]
    end

    subgraph After
        D["Consumer-A: 保留 P0, P1<br/>新增 P2"]
        E["Consumer-C: 保留 P4, P5<br/>新增 P3"]
    end

    Before -->|"P0, P1, P4, P5 消费不中断！"| After
```

**Spring Kafka 配置方式：**
```yaml
spring:
  kafka:
    consumer:
      properties:
        partition.assignment.strategy: org.apache.kafka.clients.consumer.CooperativeStickyAssignor
```

### 3. 核心参数详解

| 参数 | 默认值 | 说明 |
|------|--------|------|
| group.id | - | 消费者组ID（必填） |
| auto.offset.reset | latest | 无位移时的策略 |
| enable.auto.commit | true | 自动提交位移 |
| auto.commit.interval.ms | 5000 | 自动提交间隔 |
| max.poll.records | 500 | 单次拉取最大消息数 |
| max.poll.interval.ms | 300000 | 两次poll最大间隔 |

### 4. 位移提交策略
- 自动提交（可能丢消息/重复消费）
- 手动同步提交
- 手动异步提交
- 指定位移提交

### 5. 消费者心跳与存活
- heartbeat.thread 心跳线程
- max.poll.interval.ms 的陷阱

---

## 第四阶段：Spring Kafka 实战篇

### 1. Spring Kafka 核心组件
- KafkaTemplate：发送模板
- @KafkaListener：消费监听
- ConsumerFactory / ProducerFactory

### 2. 消息序列化
- StringSerializer / StringDeserializer
- JSON 序列化方案
- Avro 序列化（进阶）

### 3. 异常处理（核心重点）

#### 3.1 为什么异常处理这么重要？

```mermaid
flowchart LR
    P[Producer] --> K[Kafka]
    K --> C[Consumer]
    C --> Q{"消费失败怎么办？"}
    Q --> R["重试？"]
    Q --> S["跳过？"]
    Q --> L["记录日志？"]
    Q --> D["发到死信队列？"]
```

**消费失败的后果：**
1. 消息堆积：消费者卡住，后面的消息都无法处理
2. 数据丢失：如果直接跳过，业务数据不完整
3. 重复消费：重试后可能重复处理

#### 3.2 生产者异常处理

**发送失败的常见原因：**

| 异常类型 | 原因 | 处理方式 |
|---------|------|---------|
| `TimeoutException` | Broker 无响应 | 重试 |
| `SerializationException` | 消息序列化失败 | 记录日志，跳过 |
| `AuthorizationException` | 权限不足 | 告警，人工处理 |
| `RecordTooLargeException` | 消息过大 | 业务拆分或压缩 |

**关键配置：**
```yaml
spring:
  kafka:
    producer:
      retries: 3                    # 重试次数
      acks: all                     # 确认级别
      properties:
        retry.backoff.ms: 100       # 重试间隔
        request.timeout.ms: 30000   # 请求超时
```

#### 3.3 消费者异常处理与重试

**消费失败的常见原因：**

| 异常类型 | 原因 | 能否自动恢复 |
|---------|------|-------------|
| `JsonParseException` | 消息格式错误 | ❌ 不能，数据本身有问题 |
| `NullPointerException` | 数据缺失 | ❌ 不能，代码/数据问题 |
| `ConnectException` | 下游服务不可用 | ✅ 能，临时性问题 |
| `TimeoutException` | 处理超时 | ✅ 能，临时性问题 |
| `SQLException` | 数据库异常 | ✅ 能，可能临时性问题 |

**重试机制的设计：**

```mermaid
flowchart TB
    A["消费失败"] --> B{"是临时性异常吗？"}
    B -->|"是"| C["重试 N 次"]
    B -->|"否"| D["直接跳过 / 发到死信队列"]
    C --> E{"重试仍失败？"}
    E -->|"是"| F["发到死信队列"]
    E -->|"否"| G["消费成功"]

%%    style A fill:#ffcccc
%%    style D fill:#ffffcc
%%    style F fill:#ff9999
%%    style G fill:#ccffcc
```

#### 3.4 死信队列（DLQ - Dead Letter Queue）

**什么是死信队列？**

死信队列 = 存放"处理失败且无法恢复的消息"的特殊 Topic

```mermaid
flowchart LR
    subgraph Topic["demo-topic"]
        M1["消息1"] -->|"消费成功"| OK1["✓"]
        M2["消息2"] -->|"消费失败"| FAIL[重试...]
        M3["消息3"] -->|"消费成功"| OK2["✓"]
        M4["消息4"] -->|"毒丸消息"| SKIP[跳过]
        M5["消息5"] -->|"消费成功"| OK3["✓"]
    end

    FAIL --> DLT["demo-topic.DLT<br/>死信队列"]
    SKIP --> DLT

    DLT --> MANUAL["人工排查<br/>告警通知"]
```

**为什么需要死信队列？**

1. **不丢失消息**：失败的消息有据可查
2. **不阻塞消费**：问题消息不卡住正常消息
3. **便于排查**：集中的地方分析失败原因
4. **支持补偿**：修复后可以重新投递

**死信队列命名规范：**
```
原 Topic: order-created
死信 Topic: order-created.DLT (Dead Letter Topic)
           或 order-created.DLQ (Dead Letter Queue)
```

#### 3.5 异常处理最佳实践总结

```mermaid
flowchart TB
    A["消息消费失败"] --> B{"异常是否可恢复？<br/>网络超时、下游服务不可用 → 可恢复<br/>数据格式错误、业务校验失败 → 不可恢复"}
    B -->|"可恢复"| C["重试 N 次"]
    B -->|"不可恢复"| D["记录日志<br/>发到死信队列<br/>提交 offset"]
    C --> E{"重试成功？"}
    E -->|"是"| F["提交 offset"]
    E -->|"否"| G["发到死信队列<br/>提交 offset"]

%%    style A fill:#ffcccc
%%    style D fill:#ffffcc
%%    style G fill:#ff9999
%%    style F fill:#ccffcc
```

**核心原则：**
1. **区分异常类型**：可恢复 vs 不可恢复
2. **有限重试**：避免无限循环
3. **手动提交**：失败不提交，成功再提交
4. **死信兜底**：最终失败的消息不丢失
5. **告警机制**：死信队列有消息时通知人工介入

---

## 第五阶段：高阶应用篇

### 1. 消息顺序性保证

#### 1.1 为什么顺序性如此重要？

```mermaid
flowchart LR
    subgraph 场景["电商订单场景"]
        A["创建订单"] --> B["支付订单"]
        B --> C["发货通知"]
    end

    subgraph 错误["乱序后果"]
        D["先收到#quot;发货通知#quot;"]
        E["后收到#quot;创建订单#quot;"]
        D --> F["❌ 订单不存在，业务异常！"]
        E --> F
    end

    场景 -->|"如果乱序"| 错误

%%    style F fill:#ff6666
```

**常见的顺序性场景：**

| 场景 | 顺序要求 | 乱序后果 |
|-----|---------|---------|
| 订单状态流转 | 创建→支付→发货→完成 | 业务逻辑错误、数据不一致 |
| 账户余额变更 | 扣款→充值→查询 | 余额计算错误 |
| 配置更新 | 旧配置→新配置 | 使用错误配置 |
| 数据同步 | 增量更新按顺序 | 数据状态错乱 |

---

#### 1.2 Kafka 的顺序性边界

**核心结论：Kafka 只能保证单分区内的消息有序，不能保证全局有序。**

```mermaid
flowchart TB
    subgraph Topic["Topic: orders（3 个分区）"]
        P0["Partition 0<br/>订单A的3条消息<br/>创建→支付→发货<br/>✅ 有序"]
        P1["Partition 1<br/>订单B的3条消息<br/>创建→支付→发货<br/>✅ 有序"]
        P2["Partition 2<br/>订单C的3条消息<br/>创建→支付→发货<br/>✅ 有序"]
    end

    subgraph Global["全局视角"]
        Q["订单A、B、C 之间<br/>它们的顺序能保证吗？"]
        A["❌ 不能！<br/>三个分区并行消费，顺序不确定"]
    end

    Topic --> Global

%%    style P0 fill:#ccffcc
%%    style P1 fill:#ccffcc
%%    style P2 fill:#ccffcc
%%    style A fill:#ffcccc
```

**为什么不能全局有序？**

Kafka 并行架构决定：

Topic 分区的意义就是【并行处理】

```
Partition 0 ──→ Consumer-A 处理
Partition 1 ──→ Consumer-B 处理
Partition 2 ──→ Consumer-C 处理
```

三个消费者并行工作，谁先处理完是不确定的，所以不同分区的消息无法保证顺序。

---

#### 1.3 如何实现顺序消息？

**核心方案：将需要保证顺序的消息发送到同一个分区。**

```mermaid
flowchart TB
    subgraph Producer["生产者"]
        A["订单A的消息<br/>Key=order-A"]
        B["订单B的消息<br/>Key=order-B"]
        C["订单C的消息<br/>Key=order-C"]
    end

    subgraph Partitioner["Hash 分区器"]
        P["hash(order-A) % 3 = 1<br/>hash(order-B) % 3 = 2<br/>hash(order-C) % 3 = 0"]
    end

    subgraph Topic["Topic: orders（3 个分区）"]
        P0["Partition 0<br/>订单C的所有消息<br/>创建→支付→发货"]
        P1["Partition 1<br/>订单A的所有消息<br/>创建→支付→发货"]
        P2["Partition 2<br/>订单B的所有消息<br/>创建→支付→发货"]
    end

    A --> Partitioner
    B --> Partitioner
    C --> Partitioner
    Partitioner --> P0
    Partitioner --> P1
    Partitioner --> P2

%%    style P0 fill:#e6f3ff
%%    style P1 fill:#ccffcc
%%    style P2 fill:#fff3e6
```

**关键点：**

| 要素 | 说明 |
|-----|------|
| **消息 Key** | 相同 Key 的消息会被路由到同一分区 |
| **分区算法** | `partition = hash(key) % numPartitions` |
| **Hash 一致性** | 只要 Key 相同，Hash 结果永远相同 |
| **结果** | 同一 Key 的所有消息都在同一分区，保持顺序 |

---

#### 1.4 重试导致的乱序问题

**场景：即使发送到同一分区，重试也可能导致乱序！**

```mermaid
sequenceDiagram
    participant P as Producer
    participant K as Kafka

    Note over P: 发送消息1 (seq=1)
    P->>K: 发送消息1
    K--xP: 超时未响应

    Note over P: 发送消息2 (seq=2)
    P->>K: 发送消息2
    K-->>P: 成功 ✓

    Note over P: 重试消息1
    P->>K: 重试发送消息1
    K-->>P: 成功 ✓

    Note over K: 分区内消息顺序<br/>消息2(seq=2) → 消息1(seq=1)<br/>❌ 乱序了！
```

**问题根源：**

重试乱序的原因：

配置 `max.in.flight.requests.per.connection = 5`

含义：Producer 可以同时发送 5 条消息，不需要等待响应

时序：
```
1. 发送消息1（未响应）
2. 发送消息2（未响应）
3. 消息2 先成功
4. 消息1 超时，触发重试
5. 消息1 重试成功
6. 最终顺序：消息2 → 消息1（乱序！）
```

---

#### 1.5 防乱序方案对比

```mermaid
flowchart TB
    A["重试导致乱序"] --> B["选择解决方案"]

    B --> C["方案A：开启幂等性<br/>（推荐）"]
    B --> D["方案B：限制并发请求数为1<br/>（牺牲吞吐）"]

    C --> E["enable.idempotence = true<br/>max.in.flight.requests <= 5"]
    C --> F["原理：Broker 维护序列号<br/>即使重试乱序到达<br/>也能按序列号正确排序"]

    D --> G["max.in.flight.requests = 1"]
    D --> H["原理：一次只能发一条<br/>必须等前一条成功才能发下一条<br/>自然不会乱序，但吞吐量极低"]

    E --> I["✅ 推荐：顺序+吞吐兼得"]
    G --> J["⚠️ 仅用于极端场景"]

%%    style I fill:#ccffcc
%%    style J fill:#ffffcc
```

**方案对比：**

| 方案 | 配置 | 优点 | 缺点 | 适用场景 |
|-----|------|-----|------|---------|
| **开启幂等性** | `enable.idempotence=true`<br/>`max.in.flight.requests <= 5` | 顺序+吞吐兼得 | 只能防单 Producer 会话内的重试乱序 | **99% 场景推荐** |
| **限制并发请求** | `max.in.flight.requests=1` | 绝对不乱序 | 吞吐量大幅下降 | 极端严格顺序场景 |

---

#### 1.6 幂等性如何保证顺序？

```mermaid
sequenceDiagram
    participant P as Producer (PID=1001)
    participant K as Kafka Broker

    Note over P: 开启幂等性后，每条消息带序列号

    P->>K: 消息1 (PID=1001, Seq=0)
    K-->>P: 确认成功，记录 seq=0

    P->>K: 消息2 (PID=1001, Seq=1)
    K--xP: 超时

    P->>K: 消息3 (PID=1001, Seq=2)
    K-->>P: 确认成功，记录 seq=2

    Note over K: Broker 已记录：<br/>Partition 收到的最大 seq=2

    P->>K: 重试消息2 (PID=1001, Seq=1)
    Note over K: 检测 seq=1 < 2<br/>说明这是重试的旧消息<br/>但仍然接收并正确排序
    K-->>P: 确认成功

    Note over K: 最终存储顺序：<br/>消息1(seq=0) → 消息2(seq=1) → 消息3(seq=2)<br/>✅ 顺序正确！
```

**幂等性原理：**

幂等性保证顺序的机制：

每个 Producer 分配唯一 PID（Producer ID），每条消息携带单调递增的 Sequence Number

Broker 维护状态：
```
Map<Key: (PID, Partition), Value: SeqNum>

// 示例
(PID=1001, P0) -> maxSeq = 2
(PID=1001, P1) -> maxSeq = 5
```

消息到达时的处理逻辑：
- `seq == maxSeq + 1` → 正常接受，更新 maxSeq
- `seq <= maxSeq` → 重试消息，仍然接受（保证顺序）
- `seq > maxSeq + 1` → 异常，说明有消息丢失

---

#### 1.7 完整的顺序消息配置清单

```yaml
# ========================================
# Producer 配置（顺序消息必配）
# ========================================
spring:
  kafka:
    producer:
      # 【关键1】消息 Key 必须设置！
      # 相同 Key 的消息会路由到同一分区

      # 【关键2】开启幂等性
      properties:
        enable.idempotence: true

        # 【关键3】最大并发请求数 <= 5
        # 开启幂等性后，可以设为 5 不影响顺序
        max.in.flight.requests.per.connection: 5

        # 【关键4】重试次数
        retries: 3

      # 【关键5】确认级别
      acks: all
```

**消费端注意事项：**

消费端顺序处理要点：

**1. 单线程消费**
- 同一分区内，Kafka 保证按顺序投递
- 消费者必须逐条处理，不能多线程并行

**2. 如果需要多线程消费**
- 按分区分配线程（每个分区一个线程）
- 或在消费者内部做有序队列

**3. 批量消费时的顺序**
- 批量消息来自同一分区，按顺序排列
- 但如果批量处理失败重试，可能影响顺序

---

#### 1.8 常见问题与解答

**Q1：为什么不用单分区来保证全局有序？**

```
答：可以，但不推荐。

单分区的问题：
1. 吞吐量受限：只能有一个消费者处理
2. 没有并行能力：失去了 Kafka 分区的优势
3. 扩展困难：无法水平扩展

建议：根据业务 Key 分区，不同 Key 并行，同一 Key 顺序。
```

**Q2：如果分区数变了，Hash 路由会变吗？**

```
答：会！分区扩容后，相同 Key 可能路由到不同分区。

解决方案：
1. 提前规划好分区数，避免频繁扩容
2. 如果必须扩容，需要考虑旧数据的处理
3. 使用一致性 Hash 算法（高级用法）
```

**Q3：多 Producer 实例发送相同 Key，顺序能保证吗？**

```
答：不能完全保证！

场景：两个 Producer 实例同时发送订单A的消息
- Producer-1 发送 "创建订单A"
- Producer-2 发送 "支付订单A"

这两个 Producer 的消息可能交叉。

解决方案：
- 业务层控制：同一 Key 的消息由同一个 Producer 发送
- 或使用 Kafka 事务消息
```

---

### 2. 消息重复与幂等
- 消息重复产生的原因
- 业务幂等设计

### 3. 高并发场景优化
- 批量消费配置
- 异步处理提升吞吐
- 消费者动态扩容

### 4. Kafka 监控

#### 4.1 UI 界面级工具

| 工具 | 说明 |
|------|------|
| **UI for Apache Kafka** (Provectus) | ⭐ 推荐！现代化 UI，支持 Kafka 3.x + KRaft 模式 |
| Kafdrop | 轻量级，适合快速部署 |
| Redpanda Console | 功能丰富，支持 Schema Registry |

> ⚠️ **避坑提醒**：
> - Kafka Manager（CMAK）已停止维护，对 Kafka 3.x + KRaft 支持极差，**不推荐使用**
> - Kafka Eagle 界面老旧，功能偏重，不推荐

#### 4.2 企业级监控方案

```mermaid
flowchart LR
    A["Kafka Broker"] --> B["JMX Exporter<br/>暴露指标"]
    B --> C["Prometheus<br/>采集存储"]
    C --> D["Grafana<br/>可视化大盘"]
    D --> E["AlertManager<br/>告警通知"]
```

**核心监控指标：**

| 指标类别 | 关键指标 | 说明 |
|---------|---------|------|
| 消费延迟 | Consumer Lag | 消费者落后多少消息 |
| 生产流量 | BytesInPerSec | 每秒写入字节数 |
| 消费流量 | BytesOutPerSec | 每秒读取字节数 |
| 副本状态 | UnderReplicatedPartitions | 副本不足的分区数 |
| ISR 变化 | ISRShrinks/ISRExpands | ISR 列表变化 |

---

## 第六阶段：面试高频考点

### 1. Kafka 如何保证消息不丢失？

**答：需要端到端（Producer - Broker - Consumer）的协同配合：**

```mermaid
flowchart TB
    subgraph Producer["Producer 端"]
        P1["✅ 异步回调发送，不使用 Fire-and-Forget"]
        P2["✅ acks = all 或 -1，等待所有 ISR 副本确认"]
        P3["✅ retries = 3 或更大，发送失败自动重试"]
    end

    subgraph Broker["Broker 端"]
        B1["✅ replication.factor >= 3，至少 3 个副本"]
        B2["✅ min.insync.replicas >= 2，ISR 中至少 2 个副本存活"]
        B3["✅ unclean.leader.election.enable = false<br/>禁止落后太多的副本竞选 Leader"]
    end

    subgraph Consumer["Consumer 端"]
        C1["✅ enable.auto.commit = false，关闭自动提交"]
        C2["✅ 业务逻辑处理成功后<br/>手动 acknowledgment.acknowledge()"]
    end

    Producer --> Broker --> Consumer

%%    style Producer fill:#e6f3ff
%%    style Broker fill:#e6ffe6
%%    style Consumer fill:#fff3e6
```

### 2. Kafka 如何保证消息顺序性？

**答：Kafka 只能保证"单分区内消息绝对有序"，不能保证全局有序。**

**解决方案：**

```mermaid
flowchart TB
    subgraph Producer["生产端：相同 Key → 相同 Partition"]
        A["订单 123 的 3 条消息<br/>Key 都是 'order-123'"]
        A --> B["Hash 分区算法"]
        B --> C["都路由到 Partition-2"]
    end

    subgraph Partition["单分区内，消息天然有序！"]
        D["P2: 创建订单123 → 支付订单123 → 发货订单123"]
    end

    Producer --> Partition

%%    style D fill:#ccffcc
```

**配置防乱序：**

| 方案 | 配置 | 说明 |
|------|------|------|
| 方案 A（推荐） | `enable.idempotence = true`<br/>`max.in.flight.requests.per.connection <= 5` | 开启幂等性，底层通过 Sequence Number 保证单分区防乱序 |
| 方案 B（牺牲吞吐） | `enable.idempotence = false`<br/>`max.in.flight.requests.per.connection = 1` | 一次只能发一个请求，自然不会乱序 |

### 3. Kafka 如何解决消息重复问题？

**答：分为系统层面和业务层面。**

```mermaid
flowchart LR
    subgraph System["系统层面：生产者幂等性"]
        S1["enable.idempotence = true"]
        S2["Kafka 给每个 Producer 分配唯一 PID"]
        S3["每条消息分配单调递增的 Sequence Number"]
        S4["Broker 缓存 PID, Partition, SeqNum 状态"]
        S5["收到 SeqNum <= 已缓存的最大序号 → 拒绝 重复"]
        S1 --> S2 --> S3 --> S4 --> S5
        S5 --> S6["局限：只能防止单次会话内的重试重复<br/>Producer 重启后 PID 变化"]
    end

    subgraph Business["业务层面（王道）"]
        B1["方案 1：数据库唯一索引<br/>CREATE UNIQUE INDEX uk_order ON orders order_id<br/>重复插入 → 报错 → 视为已处理"]
        B2["方案 2：Redis SETNX<br/>SETNX message:123 'processed'<br/>返回 0 → 已存在 → 跳过处理"]
        B3["方案 3：乐观锁/状态机<br/>UPDATE orders SET status=1 WHERE order_id=123 AND status=0<br/>影响行数=0 → 已被处理过 → 跳过"]
    end

    System --> Business

    Conclusion["结论：无论系统层面怎么配置，消费者端都必须做业务幂等！"]

%%    style S6 fill:#ffffcc
%%    style Conclusion fill:#ffcccc
```

### 4. Kafka 为什么快？

**答：五个核心武器：**

```mermaid
flowchart LR
    subgraph Weapons["Kafka 高性能五支柱"]
        W1["1️⃣ Page Cache<br/>绕过 JVM 堆内存，直接使用 OS 层面的页缓存<br/>避免 GC 停顿，利用 OS 预读和后写机制"]
        W2["2️⃣ 顺序写 Sequential I/O<br/>消息追加到日志末尾，不随机写入<br/>顺序写比随机写快 6000 倍！"]
        W3["3️⃣ 零拷贝 Zero-Copy<br/>Consumer 拉取时使用 sendfile 系统调用<br/>Page Cache → 网卡缓冲 → Consumer<br/>数据不经过应用层"]
        W4["4️⃣ 批处理 Batching<br/>RecordAccumulator + Sender 线程<br/>小消息攒批发送，减少网络请求"]
        W5["5️⃣ 数据压缩<br/>支持 lz4, zstd, gzip 等压缩算法<br/>降低网络带宽开销"]
    end

    W1 --> W2 --> W3 --> W4 --> W5

%%    style W1 fill:#e6f3ff
%%    style W2 fill:#e6ffe6
%%    style W3 fill:#fff3e6
%%    style W4 fill:#ffe6f3
%%    style W5 fill:#f3e6ff
```

### 5. Kafka 的事务消息怎么用？

**答：Kafka 事务主要解决"Exactly-Once（精确一次）"语义。**

**典型场景：Consume-Transform-Produce**

```mermaid
flowchart LR
    A["Topic A<br/>消费"] --> B["应用处理"]
    B --> C["Topic B<br/>生产"]
    B --> D["提交 Offset"]

    subgraph Transaction["同一事务中"]
        C
        D
    end

%%    style Transaction fill:#ffffcc
```

**配置要求：**
1. `enable.idempotence = true`（必须先开启幂等）
2. 配置唯一的 `transactional.id`

**代码示例：**
```
kafkaTemplate.executeInTransaction(kt -> {
    // 发送消息到下游 Topic
    kt.send("topic-b", message);

    // 提交当前消费的 Offset
    // 这两个操作在同一个事务中
    // 要么都成功，要么都回滚
    return null;
});
```

### 6. Kafka 的 Rebalance 机制是什么？

**答：参见第三阶段第 2 节，重点掌握：**
- 触发时机（消费者变化、Topic 变化、分区变化）
- STW 问题（传统策略下所有消费者停顿）
- 协作粘性分配（CooperativeStickyAssignor）只易主必要的分区

---

## 学习路径建议

```mermaid
flowchart LR
    A["基础概念"] --> B["简单 Demo"] --> C["参数调优"] --> D["异常处理"] --> E["高阶应用"] --> F["面试总结"]

    A -.-> A1["理解核心<br/>概念定义"]
    B -.-> B1["动手实践<br/>发送消费"]
    C -.-> C1["理解原理<br/>双线程模型"]
    D -.-> D1["生产必备<br/>重试+DLQ"]
    E -.-> E1["性能优化<br/>监控告警"]
    F -.-> F1["巩固提升<br/>满分答案"]
```

建议边学边做实验，每个知识点都通过代码验证！

---

## 附录：Kafka 配置层级与生效位置

### 配置层级全景图

```mermaid
flowchart TB
    subgraph Producer["Producer 配置<br/>(客户端)"]
        P1["application.yml<br/>spring.kafka.producer.*"]
        P2["@Bean ProducerFactory<br/>手动配置"]
    end

    subgraph Consumer["Consumer 配置<br/>(客户端)"]
        C1["application.yml<br/>spring.kafka.consumer.*"]
        C2["@Bean ConsumerFactory<br/>手动配置"]
    end

    subgraph Topic["Topic 配置<br/>(服务端资源)"]
        T1["@Bean NewTopic<br/>代码创建 Topic"]
        T2["命令行创建<br/>kafka-topics.sh --create"]
        T3["AdminClient API<br/>编程创建"]
    end

    subgraph Broker["Broker 配置<br/>(服务端基础设施)"]
        B1["docker-compose.yml<br/>环境变量"]
        B2["server.properties<br/>配置文件"]
    end

    Broker --> Topic --> Producer
    Broker --> Topic --> Consumer

%%    style Producer fill:#e6f3ff
%%    style Consumer fill:#fff3e6
%%    style Topic fill:#e6ffe6
%%    style Broker fill:#ffe6e6
```

### 一、Producer 配置（客户端级别）

**配置位置：** `application.yml` 或 `@Bean ProducerFactory`

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `bootstrap.servers` | - | Kafka 集群地址（必填） |
| `key.serializer` | - | Key 序列化器（必填） |
| `value.serializer` | - | Value 序列化器（必填） |
| `acks` | all | 确认级别：0/1/all |
| `retries` | 2147483647 | 重试次数 |
| `batch.size` | 16384 | 批量发送大小（字节） |
| `linger.ms` | 0 | 批量等待时间（毫秒） |
| `buffer.memory` | 33554432 | 发送缓冲区大小 |
| `max.in.flight.requests.per.connection` | 5 | 未确认请求数 |
| `enable.idempotence` | false | 幂等性开关 |
| `compression.type` | none | 压缩算法：none/gzip/snappy/lz4/zstd |
| `max.request.size` | 1048576 | 单次请求最大字节数 |
| `request.timeout.ms` | 30000 | 请求超时时间 |

**配置示例：**

```yaml
# application.yml 方式
spring:
  kafka:
    producer:
      bootstrap-servers: localhost:9092
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.apache.kafka.common.serialization.StringSerializer
      acks: all
      retries: 3
      batch-size: 16384
      properties:
        enable.idempotence: true
        max.in.flight.requests.per.connection: 5
```

```java
// @Bean 方式（优先级更高，会覆盖 application.yml）
@Bean
public ProducerFactory<String, String> producerFactory() {
    Map<String, Object> config = new HashMap<>();
    config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
    config.put(ProducerConfig.ACKS_CONFIG, "all");
    config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
    // ... 更多配置
    return new DefaultKafkaProducerFactory<>(config);
}
```

---

### 二、Consumer 配置（客户端级别）

**配置位置：** `application.yml` 或 `@Bean ConsumerFactory`

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `bootstrap.servers` | - | Kafka 集群地址（必填） |
| `group.id` | - | 消费者组 ID（必填） |
| `key.deserializer` | - | Key 反序列化器（必填） |
| `value.deserializer` | - | Value 反序列化器（必填） |
| `enable.auto.commit` | true | 自动提交位移 |
| `auto.commit.interval.ms` | 5000 | 自动提交间隔 |
| `auto.offset.reset` | latest | 无位移策略：earliest/latest/none |
| `max.poll.records` | 500 | 单次 poll 最大消息数 |
| `max.poll.interval.ms` | 300000 | 两次 poll 最大间隔 |
| `session.timeout.ms` | 45000 | 会话超时时间 |
| `heartbeat.interval.ms` | 3000 | 心跳间隔 |
| `fetch.min.bytes` | 1 | 最小拉取字节数 |
| `fetch.max.wait.ms` | 500 | 最大等待时间 |

**配置示例：**

```yaml
# application.yml 方式
spring:
  kafka:
    consumer:
      bootstrap-servers: localhost:9092
      group-id: my-consumer-group
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      enable-auto-commit: false
      auto-offset-reset: earliest
      max-poll-records: 100
```

```java
// @Bean 方式
@Bean
public ConsumerFactory<String, String> consumerFactory() {
    Map<String, Object> config = new HashMap<>();
    config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
    config.put(ConsumerConfig.GROUP_ID_CONFIG, "my-consumer-group");
    config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
    // ... 更多配置
    return new DefaultKafkaConsumerFactory<>(config);
}
```

---

### 三、Topic 配置（服务端资源级别）

**配置位置：** `@Bean NewTopic` 或命令行或 AdminClient API

| 参数 | 说明 |
|------|------|
| `name` | Topic 名称 |
| `num.partitions` | 分区数 |
| `replication.factor` | 副本因子 |
| `min.insync.replicas` | ISR 中最小副本数（Topic 级别覆盖） |
| `cleanup.policy` | 清理策略：delete/compact |
| `retention.ms` | 消息保留时间 |
| `retention.bytes` | 每个分区最大保留字节数 |
| `segment.bytes` | 单个段文件大小 |
| `max.message.bytes` | 单条消息最大字节数 |

**配置示例：**

```java
// @Bean 方式（推荐：代码即文档，启动自动创建）
@Bean
public NewTopic myTopic() {
    // Topic 名, 分区数, 副本因子
    return new NewTopic("my-topic", 3, (short) 3);
}

// 带 Topic 级别参数配置
@Bean
public NewTopic myTopicWithConfig() {
    return TopicBuilder.name("my-topic")
            .partitions(3)
            .replicas(3)
            .config(TopicConfig.MIN_INSYNC_REPLICAS_CONFIG, "2")
            .config(TopicConfig.RETENTION_MS_CONFIG, "86400000")  // 7天
            .build();
}
```

```bash
# 命令行方式
kafka-topics.sh --create \
  --topic my-topic \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 3 \
  --config min.insync.replicas=2
```

---

### 四、Broker 配置（服务端基础设施级别）

**配置位置：** `docker-compose.yml` 或 `server.properties`

> ⚠️ **重要：Broker 配置必须在 Kafka 启动前设置，客户端无法修改！**

#### 4.1 核心配置

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `broker.id` | - | Broker 唯一标识 |
| `listeners` | PLAINTEXT://:9092 | 监听地址 |
| `advertised.listeners` | - | 对外广播地址 |
| `num.partitions` | 1 | 默认分区数 |
| `default.replication.factor` | 1 | 默认副本因子 |
| `min.insync.replicas` | 1 | ISR 最小副本数（Broker 默认值） |
| `unclean.leader.election.enable` | false | 是否允许非 ISR 副本当选 Leader |
| `auto.create.topics.enable` | true | 是否自动创建 Topic |

#### 4.2 日志与存储

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `log.dirs` | /tmp/kafka-logs | 数据存储目录 |
| `log.retention.hours` | 168 | 日志保留时间（小时） |
| `log.retention.bytes` | -1 | 每个分区最大保留字节数 |
| `log.segment.bytes` | 1073741824 | 单个段文件大小（1GB） |
| `log.cleanup.policy` | delete | 清理策略 |

#### 4.3 KRaft 模式（Kafka 3.x 无 Zookeeper）

| 参数 | 说明 |
|------|------|
| `node.id` | 节点 ID |
| `process.roles` | 角色：broker / controller / broker,controller |
| `controller.quorum.voters` | 控制器投票者列表 |
| `cluster.id` | 集群 ID（Base64 编码） |

**配置示例（docker-compose.yml）：**

```yaml
services:
  kafka:
    image: bitnami/kafka:3.7.0
    environment:
      # 基础配置
      - KAFKA_CFG_NODE_ID=1
      - KAFKA_CFG_PROCESS_ROLES=broker,controller

      # 监听器配置
      - KAFKA_CFG_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093
      - KAFKA_CFG_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092
      - KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT

      # 副本与可靠性配置（重要！）
      - KAFKA_CFG_DEFAULT_REPLICATION_FACTOR=3      # 默认副本数
      - KAFKA_CFG_MIN_INSYNC_REPLICAS=2             # ISR 最小副本数
      - KAFKA_CFG_UNCLEAN_LEADER_ELECTION_ENABLE=false

      # 日志配置
      - KAFKA_CFG_LOG_RETENTION_HOURS=168           # 7天
      - KAFKA_CFG_AUTO_CREATE_TOPICS_ENABLE=true    # 自动创建 Topic
```

---

### 五、配置优先级总结

```mermaid
flowchart LR
    subgraph Priority["优先级（从高到低）"]
        A["1. Topic 级别配置<br/>创建 Topic 时指定<br/>最高优先级"]
        B["2. Broker 级别配置<br/>docker-compose / server.properties<br/>作为默认值"]
        C["3. @Bean 手动配置<br/>覆盖 application.yml<br/>同一项目中生效"]
        D["4. application.yml<br/>Spring Boot 自动配置<br/>最低优先级"]
    end

    A --> B --> C --> D

%%    style A fill:#ff9999
%%    style B fill:#ffcc99
%%    style C fill:#ffff99
%%    style D fill:#ccff99
```

### 六、常见误区纠正

| 误区 | 正确做法 |
|------|---------|
| ❌ 在 `application.yml` 的 `producer.properties` 中配置 `min.insync.replicas` | ✅ 这是 Broker/Topic 配置，客户端设置无效。应在 docker-compose 或 Topic 创建时配置 |
| ❌ 认为 `acks=all` 就能保证不丢消息 | ✅ 还需要 `min.insync.replicas >= 2` 和副本因子 `>= 3` 配合 |
| ❌ Topic 的副本因子设为 1 | ✅ 单机开发可以，生产环境必须 `>= 3` |
| ❌ 同时配置 application.yml 和 @Bean | ✅ @Bean 会覆盖 application.yml，建议统一使用一种方式 |

### 七、生产环境配置清单

```yaml
# docker-compose.yml（Broker 级别）
KAFKA_CFG_DEFAULT_REPLICATION_FACTOR: 3
KAFKA_CFG_MIN_INSYNC_REPLICAS: 2
KAFKA_CFG_UNCLEAN_LEADER_ELECTION_ENABLE: false
KAFKA_CFG_AUTO_CREATE_TOPICS_ENABLE: false  # 生产建议关闭自动创建

# Topic 创建（Topic 级别）
partitions: 6                    # 分区数根据吞吐量规划
replication.factor: 3            # 副本数
min.insync.replicas: 2           # 覆盖 Broker 默认值

# Producer 配置（客户端）
acks: all
enable.idempotence: true
retries: 3

# Consumer 配置（客户端）
enable.auto.commit: false
auto.offset.reset: earliest
```

> 💡 **一句话总结：**
> - **Producer/Consumer 配置**：客户端说了算，`application.yml` 或 `@Bean` 都可以
> - **Topic 配置**：创建 Topic 时指定，`@Bean NewTopic` 或命令行
> - **Broker 配置**：部署时确定，必须在 `docker-compose.yml` 中配置

