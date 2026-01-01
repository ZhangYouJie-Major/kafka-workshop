# Kafka Spring Boot 学习示例项目

这是一个全功能的Kafka学习项目，使用Spring Boot框架构建，包含生产者、消费者、管理操作等完整示例。

## 📚 项目概述

本项目是专门为Kafka新手设计的学习项目，通过实际可运行的代码示例，帮助你深入理解Kafka的各种功能和使用场景。

### 主要特性

- ✅ **完整的生产者示例** - 同步/异步发送、事务、批量发送
- ✅ **多种消费者模式** - 自动提交、手动提交、批量消费
- ✅ **消费者组演示** - 负载均衡、再平衡机制
- ✅ **集群管理功能** - 主题管理、消费者组管理
- ✅ **REST API接口** - 通过Web接口测试所有功能
- ✅ **Swagger文档** - 自动生成的API文档
- ✅ **事务支持** - 演示Kafka事务特性
- ✅ **Kafka Streams流处理** - WordCount示例、实时统计、窗口聚合
- ✅ **详细的中文注释** - 每个类和方法都有详细说明

## 🚀 快速开始

### 环境要求

- Java 8 或更高版本
- Maven 3.6+
- Kafka 2.8+ (已在宝塔中配置)

### 配置Kafka连接

修改 `src/main/resources/application.yml` 中的Kafka服务器地址：

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092  # 改为你的Kafka服务器地址
```

### 构建项目

```bash
# 进入项目目录
cd /Users/zhangyoujie/Desktop/workspace/kafka-springboot-demo

# 使用Maven构建
mvn clean package
```

### 运行项目

```bash
# 方式1：使用Maven运行
mvn spring-boot:run

# 方式2：运行jar包
java -jar target/kafka-springboot-demo-1.0.0.jar
```

### 访问应用

启动成功后，可以通过以下地址访问：

- **应用首页**: http://localhost:8090
- **Swagger文档**: http://localhost:8090/swagger-ui.html
- **健康检查**: http://localhost:8090/actuator/health

## 📂 项目结构

```
kafka-springboot-demo/
├── src/main/java/com/kafka/demo/
│   ├── config/          # 配置类
│   │   ├── KafkaConfig.java         # Kafka基础配置
│   │   ├── KafkaProducerConfig.java # 生产者配置
│   │   └── KafkaConsumerConfig.java # 消费者配置
│   ├── model/           # 数据模型
│   │   ├── Message.java  # 消息实体
│   │   ├── User.java     # 用户实体
│   │   ├── Order.java    # 订单实体
│   │   └── Event.java    # 事件实体
│   ├── producer/        # 生产者示例
│   │   ├── BasicProducer.java         # 基础生产者
│   │   └── TransactionalProducer.java # 事务生产者
│   ├── consumer/        # 消费者示例
│   │   ├── BasicConsumer.java      # 基础消费者
│   │   └── ConsumerGroupDemo.java  # 消费者组示例
│   ├── streaming/       # 流处理示例
│   │   ├── WordCountStreamProcessor.java      # WordCount流处理
│   │   └── MessageStatsStreamProcessor.java   # 消息统计流处理
│   ├── admin/           # 管理操作
│   │   └── KafkaAdminService.java  # 管理服务
│   ├── service/         # 业务服务
│   │   └── ProducerService.java    # 生产者服务
│   ├── controller/      # REST API
│   │   ├── ProducerController.java # 生产者API
│   │   ├── AdminController.java    # 管理API
│   │   └── StreamsController.java  # 流处理API
│   └── KafkaApplication.java       # 主启动类
└── src/main/resources/
    ├── application.yml          # 主配置文件
    └── logback-spring.xml       # 日志配置
```

## 🎯 功能示例

### 1. 发送消息

#### 发送文本消息
```bash
curl -X POST "http://localhost:8090/api/producer/send/text" \
  -H "Content-Type: application/x-www-form-urlencoded" \
  -d "topic=demo-topic&content=Hello Kafka"
```

#### 发送JSON消息
```bash
curl -X POST "http://localhost:8090/api/producer/send/json" \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "demo-topic",
    "message": {
      "content": "测试消息",
      "type": "TEXT"
    }
  }'
```

### 2. 管理主题

#### 创建主题
```bash
curl -X POST "http://localhost:8090/api/admin/topics" \
  -H "Content-Type: application/x-www-form-urlencoded" \
  -d "topicName=test-topic&partitions=3&replicationFactor=1"
```

#### 查看所有主题
```bash
curl -X GET "http://localhost:8090/api/admin/topics"
```

### 3. 查看消费者组

```bash
curl -X GET "http://localhost:8090/api/admin/consumer-groups"
```

### 4. Kafka Streams流处理

#### 发送WordCount测试数据
```bash
curl -X POST "http://localhost:8090/api/streams/test/wordcount" \
  -H "Content-Type: application/x-www-form-urlencoded" \
  -d "text=hello world hello kafka streams kafka is awesome"
```

#### 查询单词统计结果
```bash
# 查询所有单词统计
curl -X GET "http://localhost:8090/api/streams/wordcount"

# 查询特定单词
curl -X GET "http://localhost:8090/api/streams/wordcount/hello"
```

#### 查看Streams状态
```bash
curl -X GET "http://localhost:8090/api/streams/status"
```

#### 查询消息类型统计
```bash
curl -X GET "http://localhost:8090/api/streams/message-stats/types"
```

## 📖 核心概念说明

### 生产者（Producer）

生产者负责发送消息到Kafka。本项目演示了：

- **同步发送** - 等待服务器确认
- **异步发送** - 立即返回，通过回调处理结果
- **批量发送** - 提高吞吐量
- **事务发送** - 保证消息原子性

### 消费者（Consumer）

消费者从Kafka读取消息。本项目演示了：

- **自动提交偏移量** - 最简单但可能丢失消息
- **手动提交偏移量** - 更精确的控制
- **批量消费** - 一次处理多条消息
- **消费者组** - 实现负载均衡

### 主题和分区

- **主题（Topic）** - 消息的分类
- **分区（Partition）** - 主题的物理存储单元
- **副本（Replica）** - 数据冗余备份

### Kafka Streams（流处理）

Kafka Streams是用于构建实时流处理应用的客户端库。本项目演示了:

- **WordCount** - 经典的词频统计示例
  - 从输入主题读取文本
  - 分词、分组、计数
  - 结果写入输出主题

- **实时统计** - 实用的流处理场景
  - 按消息类型统计
  - 时间窗口聚合（5分钟窗口）
  - 按发送者统计
  - 消息长度分布分析

- **状态存储** - 可查询的状态存储
  - 查询单词统计结果
  - 查询消息类型统计
  - 实时查询处理中的数据

## 🔧 配置说明

### 关键配置项

```yaml
# 生产者配置
spring.kafka.producer:
  acks: all              # 确认模式
  retries: 3             # 重试次数
  batch-size: 16384      # 批量大小
  compression-type: snappy # 压缩类型

# 消费者配置
spring.kafka.consumer:
  group-id: demo-group   # 消费者组ID
  auto-offset-reset: earliest # 偏移量重置策略
  enable-auto-commit: false    # 是否自动提交

# Kafka Streams配置
spring.kafka.streams:
  application-id: kafka-streams-demo  # 应用ID
  state-dir: /tmp/kafka-streams       # 状态存储目录
```

## 📝 学习路径

建议按以下顺序学习：

1. **基础阶段**
   - 运行项目，访问Swagger文档
   - 测试发送简单消息
   - 查看消费者日志

2. **进阶阶段**
   - 理解分区机制
   - 学习消费者组
   - 掌握偏移量管理
   - 尝试WordCount流处理

3. **高级阶段**
   - 使用事务
   - Kafka Streams实时统计
   - 性能优化
   - 错误处理

## 🛠️ 常见问题

### Q: 连接Kafka失败？
A: 检查`application.yml`中的`bootstrap-servers`配置是否正确

### Q: 消息发送成功但消费者收不到？
A: 检查消费者组ID和主题名称是否正确

### Q: 如何查看Kafka中的消息？
A: 可以通过管理API查看，或使用Kafka自带的命令行工具

## 📚 扩展学习

- [Apache Kafka官方文档](https://kafka.apache.org/documentation/)
- [Spring Kafka文档](https://docs.spring.io/spring-kafka/docs/current/reference/html/)
- [Kafka设计文档](https://kafka.apache.org/documentation/#design)

## 🤝 贡献

欢迎提交Issue和Pull Request！

## 📄 许可证

MIT License

---

**提示**: 记得根据实际的Kafka服务器配置修改`application.yml`文件！

祝学习愉快！ 🎉