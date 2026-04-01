# RabbitMQ MQTT 集成演示

这是一个基于 Spring Boot 的应用，演示了 RabbitMQ 与 MQTT 协议的集成。

## 前置要求

1. Java 17 或更高版本
2. Maven 3.6+ 或 Gradle 7+
3. RabbitMQ Server 3.10+

## RabbitMQ MQTT 插件

在运行此演示之前，您需要在 RabbitMQ 服务器中启用 `rabbitmq_mqtt` 插件。

### 启用 MQTT 插件

```bash
# Linux/macOS 系统
rabbitmq-plugins enable rabbitmq_mqtt

# Windows 系统 (PowerShell)
rabbitmq-plugins.bat enable rabbitmq_mqtt
```

### 验证插件是否启用

```bash
# Linux/macOS 系统
rabbitmq-plugins list

# Windows 系统 (PowerShell)
rabbitmq-plugins.bat list
```

您应该在列表中看到 `rabbitmq_mqtt`，状态为 `[E*]` 或 `[E]`。

## 项目结构

```
rabbitmq-mqtt-integration/
├── src/
│   ├── main/
│   │   ├── java/
│   │   │   └── com/
│   │   │       └── example/
│   │   │           └── rabbitmqmqtt/
│   │   │               ├── RabbitMqMqttIntegrationApplication.java  # 应用入口
│   │   │               ├── config/
│   │   │               │   ├── MqttConfig.java                    # MQTT 客户端配置
│   │   │               │   └── MqttIntegrationConfig.java         # MQTT 入站/出站适配器
│   │   │               ├── consumer/
│   │   │               │   └── MqttConsumer.java                  # MQTT 消息消费者
│   │   │               └── producer/
│   │   │                   └── MqttProducer.java                  # MQTT 消息生产者
│   │   └── resources/
│   │       └── application.yml                                    # 应用配置
│   └── test/
│       └── java/
│           └── com/
│               └── example/
│                   └── rabbitmqmqtt/
│                       └── RabbitMqMqttIntegrationApplicationTests.java
├── pom.xml                                                         # Maven 依赖
└── README.md                                                       # 项目说明
```

## 配置信息

### application.yml

```yaml
spring:
  application:
    name: rabbitmq-mqtt-integration

mqtt:
  broker:
    url: tcp://localhost:1883        # MQTT 服务器地址
    username: guest                  # RabbitMQ 用户名
    password: guest                  # RabbitMQ 密码
    client-id: spring-mqtt-client    # MQTT 客户端 ID
  topic:
    publish: demo/publish            # 发布消息的主题
    subscribe: demo/subscribe        # 订阅的主题
    qos: 1                           # 服务质量级别
```

## 运行应用

### 使用 Maven

```bash
mvn spring-boot:run
```

### 使用 Gradle

```bash
gradle bootRun
```

## 功能特性

1. **MQTT 客户端连接**：建立与 RabbitMQ MQTT 服务器的连接
2. **消息发布**：向 MQTT 主题发布消息
3. **消息订阅**：订阅 MQTT 主题并处理接收到的消息
4. **周期性消息发布**：每 5 秒自动发布一次消息，演示持续发布功能
5. **JSON 消息格式**：发送带有时间戳的 JSON 格式消息

## 工作原理

1. **应用启动**：Spring Boot 应用启动并初始化 MQTT 组件
2. **建立连接**：MQTT 客户端连接到 RabbitMQ MQTT 服务器（端口 1883）
3. **订阅主题**：订阅配置的 MQTT 主题（`demo/subscribe`）
4. **发布消息**：
   - 启动时发布一条欢迎消息
   - 每 5 秒向 `demo/publish` 主题发布一条周期性消息
5. **消息消费**：处理从订阅主题接收到的消息

## 测试方法

您可以使用 MQTT 客户端工具（如 [MQTT.fx](https://mqttfx.jensd.de/) 或 [MQTT Explorer](https://mqtt-explorer.com/)）测试应用：

1. 连接到 MQTT 服务器 `tcp://localhost:1883`，用户名 `guest`，密码 `guest`
2. 订阅主题 `demo/publish`，查看应用发布的消息
3. 向主题 `demo/subscribe` 发布消息，查看应用处理消息

## 依赖项

- Spring Boot 3.2.0
- Spring Integration MQTT
- Eclipse Paho MQTT Client

## 许可证

MIT
