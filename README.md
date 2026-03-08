# miniMQ

轻量级分布式消息队列，集成 Nacos 服务发现，无 NameServer 设计。

## 特性

- ✅ 分布式集群支持
- ✅ Nacos 服务发现（无需 NameServer）
- ✅ Push/Pull 消费模式
- ✅ 集群/广播消费模式
- ✅ 文件持久化（CommitLog）
- ✅ 简单 Topic 模型

## 架构

```
miniMQ/
├── minimq-common/    # 公共模块（消息模型、协议、Nacos 工具）
├── minimq-broker/    # Broker 服务（消息存储、转发）
├── minimq-client/    # 客户端 SDK（Producer/Consumer）
└── minimq-example/   # 示例代码
```

## 快速开始

### 1. 启动 Nacos

```bash
# 确保 Nacos 运行在 localhost:8848
```

### 2. 编译项目

```bash
cd miniMQ
mvn clean package -DskipTests
```

### 3. 启动 Broker

```bash
cd minimq-broker
java -jar target/minimq-broker-1.0.0-SNAPSHOT-jar-with-dependencies.jar
```

### 4. 运行示例

**生产者：**
```bash
cd minimq-example
java -cp target/minimq-example-1.0.0-SNAPSHOT.jar:../minimq-client/target/minimq-client-1.0.0-SNAPSHOT.jar:../minimq-common/target/minimq-common-1.0.0-SNAPSHOT.jar \
  io.github.moshui.minimq.example.ProducerExample
```

**消费者：**
```bash
cd minimq-example
java -cp target/minimq-example-1.0.0-SNAPSHOT.jar:../minimq-client/target/minimq-client-1.0.0-SNAPSHOT.jar:../minimq-common/target/minimq-common-1.0.0-SNAPSHOT.jar \
  io.github.moshui.minimq.example.ConsumerExample
```

## 配置

### Broker 配置（BrokerConfig）

| 参数 | 默认值 | 说明 |
|------|--------|------|
| brokerName | DefaultBroker | Broker 名称 |
| clusterName | DefaultCluster | 集群名称 |
| port | 9876 | 监听端口 |
| nacosServerAddr | localhost:8848 | Nacos 地址 |
| storePathRootDir | ~/minimq/store | 存储根目录 |

## 使用示例

### 生产者

```java
Producer producer = new Producer("ProducerGroup1", "localhost:8848");
producer.start();

Message msg = new Message("TestTopic", "Hello miniMQ!");
SendResult result = producer.send(msg);

producer.shutdown();
```

### 消费者（Push 模式）

```java
PushConsumer consumer = new PushConsumer("ConsumerGroup1", "localhost:8848", ConsumerMode.CLUSTER);

consumer.subscribe("TestTopic", msgs -> {
    for (MessageExt msg : msgs) {
        System.out.println("Received: " + msg.getBodyStr());
    }
    return MessageListener.ConsumeResult.SUCCESS;
});

consumer.start();
// ... 运行
consumer.shutdown();
```

### 消费者（Pull 模式）

```java
PullConsumer consumer = new PullConsumer("ConsumerGroup1", "localhost:8848", ConsumerMode.CLUSTER);
consumer.start();

PullResult result = consumer.pull("TestTopic", 32);
if (result.getPullStatus() == PullResult.PullStatus.FOUND) {
    for (MessageExt msg : result.getMessageExtList()) {
        System.out.println("Received: " + msg.getBodyStr());
    }
    consumer.updateOffset("TestTopic", result.getNextBeginOffset());
}

consumer.shutdown();
```

## 协议

基于 Netty 的自定义二进制协议：
- 长度字段（4 字节）+ 序列化后的 RemotingCommand

## 后续优化

- [ ] ConsumeQueue 索引（当前为全量扫描）
- [ ] 异步刷盘
- [ ] 主从复制
- [ ] 事务消息
- [ ] 延迟消息
- [ ] 管理控制台

## License

MIT
