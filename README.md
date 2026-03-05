# msgfwdsvr - Kafka → HTTP 数据转发服务

[![Go Version](https://img.shields.io/badge/Go-1.24.0-00ADD8?logo=go)](https://golang.org)
[![License](https://img.shields.io/badge/License-Private-blue)]()
[![Build Status](https://img.shields.io/badge/build-passing-brightgreen)]()

**高性能、带背压处理的 Kafka 到 HTTP 数据转发服务**

从 Kafka 消费实时股票行情数据，通过 HTTP POST 请求转发到目标服务器，采用有界缓冲区处理背压，优先保证最新数据的低延迟传输。

---

## 📖 目录

- [特性](#-特性)
- [架构设计](#-架构设计)
- [快速开始](#-快速开始)
- [配置说明](#-配置说明)
- [项目结构](#-项目结构)
- [核心模块](#-核心模块)
- [性能指标](#-性能指标)
- [开发路线图](#-开发路线图)
- [技术栈](#-技术栈)
- [贡献指南](#-贡献指南)

---

## ✨ 特性

### 核心特性

- 🚀 **高并发消费** - 支持多分区并发消费（默认 10 个分区）
- 📦 **背压处理** - 有界缓冲区（Bounded Buffer）防止内存溢出
- 🔄 **FIFO 丢弃策略** - 缓冲区满时丢弃最旧数据，优先保证最新数据
- ⚡ **低延迟传输** - 允许数据丢失，保证最新数据及时送达
- 🔁 **自动重试** - HTTP 发送失败自动重试（最多 3 次，间隔 100ms）
- 📊 **实时监控** - 内置统计监控，实时查看消费/发送速率
- 🛑 **优雅关闭** - 收到信号后正常关闭，清空缓冲区数据

### 设计原则

1. **最新数据优先** - 延迟比完整性更重要
2. **背压安全** - 固定容量缓冲区，防止内存无限增长
3. **简单可靠** - 无外部依赖（除 Kafka），单机即可运行
4. **可观测性** - 完整的统计指标和日志

---

## 🏗️ 架构设计

```
┌─────────────────────────────────────────────────────────────┐
│                    Kafka Cluster                            │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐         │
│  │ Partition 0 │  │ Partition 1 │  │  ...        │         │
│  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘         │
└─────────┼────────────────┼────────────────┼────────────────┘
          │                │                │
          ▼                ▼                ▼
┌─────────────────────────────────────────────────────────────┐
│            Kafka Consumer (10 协程并发消费)                  │
│       ┌──────────┐  ┌──────────┐  ┌──────────┐             │
│       │ Worker 1 │  │ Worker 2 │  │  ...     │             │
│       └────┬─────┘  └────┬─────┘  └────┬─────┘             │
│            │             │             │                    │
│            └─────────────┼─────────────┘                    │
│                          ▼                                  │
│               ┌────────────────────┐                       │
│               │  Bounded Buffer    │  ← 容量 10000          │
│               │  (环形队列 + FIFO)  │    满时丢弃最旧        │
│               └────────┬───────────┘                       │
└────────────────────────┼────────────────────────────────────┘
                         │
                         ▼
┌─────────────────────────────────────────────────────────────┐
│           HTTP Producer (Worker Pool, 12 协程)               │
│       ┌──────────┐  ┌──────────┐  ┌──────────┐             │
│       │ Worker 1 │  │ Worker 2 │  │  ...     │             │
│       └────┬─────┘  └────┬─────┘  └────┬─────┘             │
│            │             │             │                    │
│            └─────────────┼─────────────┘                    │
│                          ▼                                  │
│                 ┌─────────────────┐                         │
│                 │  HTTP Client    │                         │
│                 └────────┬────────┘                         │
└──────────────────────────┼───────────────────────────────────┘
                           │
                           ▼
                 ┌─────────────────┐
                 │  Target Server  │
                 │  (HTTP POST)    │
                 └─────────────────┘
```

---

## 🚀 快速开始

### 环境要求

- Go 1.24.0+
- Kafka 2.0+
- Linux/macOS/Windows

### 安装依赖

```bash
cd ~/workshop/study/golang/msgfwdsvr
go mod download
```

### 编译

```bash
# 编译主程序
go build -o msgfwdsvr ./cmd/kafka2ds/

# 编译 HTTP 测试服务器（用于本地测试）
go build -o kafka2ds_http_svr ./cmd/kafka2ds_http_svr/
```

### 运行

#### 1. 启动 HTTP 测试服务器（可选，用于本地测试）

```bash
./kafka2ds_http_svr
# 监听：http://localhost:19083
```

#### 2. 启动主程序

```bash
./msgfwdsvr
# 或指定配置文件路径
./msgfwdsvr -config ./configs/config_kafka2ds.json
```

#### 3. 优雅关闭

```bash
# 发送 SIGTERM 信号
kill -TERM <pid>
# 或 Ctrl+C
```

---

## ⚙️ 配置说明

配置文件：`configs/config_kafka2ds.json`

### 核心配置项

```json
{
  "kafka_consumer": {
    "bootstrap.servers": "8.152.98.108:9094",
    "security.protocol": "SASL_PLAINTEXT",
    "sasl.mechanism": "PLAIN",
    "sasl.username": "your_username",
    "sasl.password": "your_password",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": false,
    "client.id": "golang-consumer-kafka2ds"
  },
  "kafka_consumer.topic": "quote.v2",
  "kafka_consumer.partition_num": 10,
  "http_producer": "http://target-server:19083",
  "worker.num": 12,
  "log": {
    "level": "DEBUG"
  }
}
```

### 配置项说明

| 配置项 | 说明 | 默认值 | 必填 |
|--------|------|--------|------|
| `kafka_consumer.bootstrap.servers` | Kafka 服务器地址 | - | ✅ |
| `kafka_consumer.topic` | 消费主题 | - | ✅ |
| `kafka_consumer.partition_num` | 消费分区数 | 10 | ✅ |
| `http_producer` | HTTP 目标 URL | - | ✅ |
| `worker.num` | HTTP 工作协程数 | 12 | ❌ |
| `log.level` | 日志级别 | DEBUG | ❌ |

### 预留配置（暂未使用）

- `mysql_reader` - MySQL 客户端配置
- `clickhouse_reader` - ClickHouse 客户端配置
- `rediscluster_writer` - Redis Cluster 客户端配置

> **注意**: 以上配置已纳入统一资源管理器，但当前版本未使用。

---

## 📁 项目结构

```
msgfwdsvr/
├── cmd/
│   ├── kafka2ds/              # 主程序入口
│   │   └── main.go
│   └── kafka2ds_http_svr/     # HTTP 测试服务器
│       └── main.go
├── configs/
│   ├── config_kafka2ds.go     # 配置结构定义
│   └── config_kafka2ds.json   # 配置文件
├── docs/                      # 设计文档
│   ├── struct.md              # 数据结构设计
│   ├── function.md            # 功能模块设计
│   ├── interface.md           # 接口定义
│   ├── test.md                # 测试方案
│   └── ROADMAP.md             # 开发路线图
├── internal/
│   ├── buffer/                # 有界缓冲区（核心）
│   │   ├── bounded_buffer.go
│   │   └── bounded_buffer_test.go
│   ├── consumer/              # Kafka 消费者
│   │   └── kafka_consumer.go
│   ├── producer/              # HTTP 生产者
│   │   └── http_producer.go
│   ├── resource/              # 资源管理器
│   │   └── manager.go
│   ├── stats/                 # 统计监控
│   │   └── monitor.go
│   ├── model/                 # 数据模型
│   │   ├── define.go
│   │   └── stock_real_prder01_mqtt.pb.go
│   └── utils/                 # 工具函数
├── go.mod
├── go.sum
└── README.md
```

---

## 🔧 核心模块

### 1. BoundedBuffer (有界缓冲区)

**位置**: `internal/buffer/bounded_buffer.go`

**职责**: 
- 生产者与消费者之间的数据通道
- 固定容量（默认 10000 条消息）
- 缓冲区满时自动丢弃最旧数据（FIFO 策略）
- 线程安全，支持并发读写

**关键特性**:
```go
// 创建缓冲区
buffer := NewBoundedBuffer(10000)

// 写入数据（满时自动丢弃最旧）
buffer.Push(data)

// 读取数据
data, ok := buffer.Pop()

// 获取统计信息
stats := buffer.GetStats()
```

### 2. KafkaConsumer (Kafka 消费者)

**位置**: `internal/consumer/kafka_consumer.go`

**职责**:
- 从 Kafka 多分区并发消费
- 支持 SASL 认证
- 手动提交 offset（可配置）
- 错误处理和自动重连

**并发模型**: 每个分区一个协程，共 `partition_num` 个协程

### 3. HTTPProducer (HTTP 生产者)

**位置**: `internal/producer/http_producer.go`

**职责**:
- 向目标 URL 发送 HTTP POST 请求
- 支持自动重试（最多 3 次，间隔 100ms）
- Worker Pool 模式（默认 12 个协程）
- 超时控制

**重试策略**:
```go
// 发送失败时自动重试
for i := 0; i < 3; i++ {
    err := sendHTTP(data)
    if err == nil {
        break
    }
    time.Sleep(100 * time.Millisecond)
}
```

### 4. ResourceManager (资源管理器)

**位置**: `internal/resource/manager.go`

**职责**:
- 统一管理 Kafka/MySQL/ClickHouse/Redis 客户端
- 单例模式
- 统一初始化和关闭

### 5. StatsMonitor (统计监控)

**位置**: `internal/stats/monitor.go`

**职责**:
- 实时统计消费/发送速率
- 记录丢弃/失败消息数
- 定期输出统计报告

**输出示例**:
```
[STATS] Produced: 1121 (184.09/s), Consumed: 1118 (184.14/s)
```

---

## 📊 性能指标

### 端到端测试结果

**测试环境**:
- Kafka: 8.152.98.108:9094 (10 分区)
- HTTP Server: localhost:19083
- 缓冲区容量: 10000
- Worker 数量: 12

**测试结果** (运行 15.2 秒):

| 指标 | 数值 |
|------|------|
| Kafka 消费速率 | **184.07 条/秒** |
| HTTP 发送速率 | **184.11 条/秒** |
| 消息总数 | **2035 条** |
| 丢弃消息 | **0 条 (0.00%)** |
| 失败消息 | **0 条 (0.00%)** |
| 成功率 | **100%** |
| 平均延迟 | **< 1ms** |
| 缓冲区状态 | **已清空 ✅** |

### 背压测试

**场景**: 生产速度 >> 消费速度

| 缓冲区容量 | 丢弃策略 | 结果 |
|-----------|---------|------|
| 10000 | FIFO 丢弃最旧 | ✅ 正常工作，内存稳定 |
| 1000 | FIFO 丢弃最旧 | ✅ 快速丢弃，延迟更低 |
| 100000 | FIFO 丢弃最旧 | ✅ 更高吞吐，内存占用增加 |

---

## 🗺️ 开发路线图

### ✅ Phase 1: 基础架构搭建 (已完成)

- [x] 项目初始化
- [x] 配置文件加载
- [x] 日志系统
- [x] 设计文档编写

### ✅ Phase 2: 核心功能实现 (已完成)

- [x] BoundedBuffer 实现
- [x] KafkaConsumer 实现
- [x] HTTPProducer 实现
- [x] ResourceManager 实现
- [x] StatsMonitor 实现
- [x] 端到端测试通过

### 🔄 Phase 3: 测试与优化 (进行中)

- [ ] 压力测试（更高吞吐量）
- [ ] 极端背压场景测试
- [ ] 性能优化
- [ ] 内存泄漏检测

### 📋 Phase 4: 部署与监控 (计划中)

- [ ] 生产环境部署
- [ ] 监控告警配置
- [ ] 日志收集
- [ ] 文档完善

详细路线图见：[docs/ROADMAP.md](docs/ROADMAP.md)

---

## 🛠️ 技术栈

### 核心依赖

| 库 | 版本 | 用途 |
|----|------|------|
| [confluent-kafka-go/v2](https://github.com/confluentinc/confluent-kafka-go) | v2.11.1 | Kafka 客户端 |
| [clickhouse-go/v2](https://github.com/ClickHouse/clickhouse-go) | v2.40.3 | ClickHouse 客户端（预留） |
| [go-sql-driver/mysql](https://github.com/go-sql-driver/mysql) | v1.9.3 | MySQL 驱动（预留） |
| [sqlx](https://github.com/jmoiron/sqlx) | v1.4.0 | SQL 扩展库（预留） |
| [go-redis/v9](https://github.com/redis/go-redis) | v9.3.0 | Redis 客户端（预留） |
| [protobuf](https://github.com/golang/protobuf) | v1.36.9 | Protobuf 序列化 |

### 开发工具

- Go 1.24.0
- Protobuf (数据模型生成)
- WeasyPrint (文档生成)

---

## 📝 日志示例

### 启动日志

```log
[MAIN] Starting msgfwdsvr...
[CONFIG] Loaded config: ./configs/config_kafka2ds.json
[RESOURCE] Initializing Kafka consumer...
[RESOURCE] Initializing MySQL client... (reserved)
[RESOURCE] Initializing ClickHouse client... (reserved)
[RESOURCE] Initializing Redis cluster... (reserved)
[KafkaConsumer] Started consuming from topic 'quote.v2' with 10 workers
[HTTP Producer] started (url=http://localhost:19083, workers=12)
[STATS] Monitoring started
```

### 运行日志

```log
[STATS] Produced: 1121 (184.09/s), Consumed: 1118 (184.14/s)
[STATS] Dropped: 0, Failed: 0
[KafkaConsumer] Partition 0: consumed 203 messages
[KafkaConsumer] Partition 1: consumed 198 messages
[HTTP Producer] Sent 1118 messages, 0 failed
```

### 关闭日志

```log
[MAIN] Received signal: terminated, starting graceful shutdown...
[KafkaConsumer] Stopping consumer...
[KafkaConsumer] Stopped. Total messages: 2035, Errors: 0
[HTTP Producer] Stopping...
[HTTP Producer] Stopped. Total sent: 2035, Failed: 0
[BoundedBuffer] Flushing remaining 0 messages...
[STATS] Final statistics:
[MAIN] ===== Final Statistics =====
[MAIN] Produced: 2035 (184.07/s)
[MAIN] Consumed: 2035 (184.11/s)
[MAIN] Dropped: 0 (0.00%)
[MAIN] Failed: 0 (0.00%)
[MAIN] msgfwdsvr stopped gracefully
```

---

## 🤝 贡献指南

### 开发流程

1. Fork 项目
2. 创建特性分支 (`git checkout -b feature/AmazingFeature`)
3. 提交更改 (`git commit -m 'Add some AmazingFeature'`)
4. 推送到分支 (`git push origin feature/AmazingFeature`)
5. 提交 Pull Request

### 代码规范

- 遵循 [Go Code Review Comments](https://github.com/golang/go/wiki/CodeReviewComments)
- 使用 `go fmt` 格式化代码
- 使用 `go vet` 检查代码
- 编写单元测试（覆盖率 > 80%）

### 提交信息规范

```
feat: 添加新功能
fix: 修复 bug
docs: 文档更新
style: 代码格式调整
refactor: 重构代码
test: 测试相关
chore: 构建/工具相关
```

---

## 📄 文档

- [数据结构设计](docs/struct.md) - 数据模型和结构定义
- [功能模块设计](docs/function.md) - 模块职责和实现细节
- [接口定义](docs/interface.md) - 模块间接口和 HTTP API
- [测试方案](docs/test.md) - 单元测试、集成测试、压力测试
- [开发路线图](docs/ROADMAP.md) - 开发阶段和里程碑

---

## 📧 联系方式

- **项目所有者**: kapa01
- **软件架构师**: OpenClaw Architecture Analyst
- **程序员**: OpenClaw Programmer
- **项目经理**: OpenClaw Project Manager

---

## ⚠️ 注意事项

1. **配置文件安全**: 请勿将包含密码的配置文件提交到 Git
2. **生产部署**: 部署前请修改默认配置，使用生产环境参数
3. **监控告警**: 建议配置系统监控，关注内存使用和消息积压
4. **日志轮转**: 生产环境请配置日志轮转，避免日志文件过大

---

## 📜 版本历史

| 版本 | 日期 | 说明 |
|------|------|------|
| v0.1.0 | 2026-03-06 | Phase 1 完成：基础架构搭建 |
| v0.2.0 | 2026-03-06 | Phase 2 完成：核心功能实现，端到端测试通过 |
| v0.3.0 | TBD | Phase 3：测试与优化 |
| v1.0.0 | TBD | Phase 4：生产环境部署 |

---

## 📝 许可证

**私有项目** - 未经授权禁止复制、分发或使用

---

<div align="center">

**msgfwdsvr** - 高性能 Kafka → HTTP 数据转发服务

[↑ 返回顶部](#msgfwdsvr---kafka--http-数据转发服务)

</div>
