# 开发路线图 (ROADMAP.md)

## 项目概述

**项目名称**: msgfwdsvr (Kafka → HTTP 数据转发服务)

**核心目标**: 构建高可靠、低延迟的数据管道，从 Kafka 消费股票行情数据并通过 HTTP POST 转发

**技术栈**: Golang + confluent-kafka-go + 环形队列缓冲区

**核心难点**: 解决生产者速度 > 消费者速度的背压问题，采用**有界缓冲区 + FIFO 丢弃策略**

---

## 阶段划分

```
┌────────────────────────────────────────────────────────────────┐
│  Phase 1        Phase 2        Phase 3        Phase 4          │
│  基础架构       核心实现       测试优化       部署上线          │
│  (1 周)         (2 周)         (1 周)         (1 周)            │
│                                                             │
│  ████████       ████████████   ████████       ████████        │
│                                                             │
│  第 1 周          第 2-3 周        第 4 周          第 5 周          │
└────────────────────────────────────────────────────────────────┘
```

---

## Phase 1: 基础架构搭建（第 1 周）

### 目标
完成项目骨架、核心数据结构、配置文件加载

### 任务清单

#### ✅ 1.1 项目初始化
- [x] 确认项目路径：`~/workshop/study/golang/msgfwdsvr`
- [x] 确认配置文件：`configs/config_kafka2ds.json`
- [x] 确认数据模型：`internal/model/stock_real_prder01_mqtt.pb.go`
- [ ] 初始化 Go 模块（如未完成）：`go mod tidy`

#### ✅ 1.2 设计文档编写
- [x] `docs/struct.md` - 数据结构设计
- [x] `docs/function.md` - 功能模块设计
- [x] `docs/interface.md` - 接口定义
- [x] `docs/test.md` - 测试方案
- [x] `docs/ROADMAP.md` - 开发路线图

#### 🔲 1.3 核心数据结构实现
- [ ] `internal/buffer/bounded_buffer.go`
  - [ ] 环形队列实现
  - [ ] Push 方法（满时丢弃最旧）
  - [ ] Pop 方法（阻塞式）
  - [ ] TryPop 方法（非阻塞）
  - [ ] Close 方法
  - [ ] 线程安全保证

#### 🔲 1.4 配置加载验证
- [ ] 验证 `configs.GetInstance_Kafka2Ds()` 正常工作
- [ ] 确认所有配置项可正确读取
- [ ] 添加配置校验逻辑

**交付物**:
- ✅ 完整的设计文档（5 个）
- 🔲 可运行的 BoundedBuffer 实现
- 🔲 配置加载验证通过

**验收标准**:
- BoundedBuffer 单元测试通过率 100%
- 配置加载无错误
- 设计文档评审通过

---

## Phase 2: 核心功能实现（第 2-3 周）

### 目标
完成 Kafka Consumer、HTTP Producer、Stats Monitor 等核心模块

### 任务清单

#### 🔲 2.1 Kafka Consumer 模块
- [ ] `internal/consumer/kafka_consumer.go`
  - [ ] 创建 Consumer 实例
  - [ ] 多分区并发消费（每个 partition 一个 goroutine）
  - [ ] Protobuf 消息解析
  - [ ] 推送到 BoundedBuffer
  - [ ] Offset 管理（手动/自动提交）
  - [ ] 错误处理和重试
  - [ ] 优雅关闭

**关键代码**:
```go
func (kc *KafkaConsumer) consumePartition(partition int32) {
    for {
        ev := kc.consumer.Poll(100)
        if msg, ok := ev.(*kafka.Message); ok {
            // 解析 Protobuf
            data := &model.RealMqttPrder01{}
            proto.Unmarshal(msg.Value, data)
            
            // 推送到缓冲区
            kc.buffer.Push(data)
            
            // 提交 offset
            kc.consumer.CommitMessage(msg)
        }
    }
}
```

#### 🔲 2.2 HTTP Producer 模块
- [ ] `internal/producer/http_producer.go`
  - [ ] 创建 HTTP Client（配置超时）
  - [ ] Worker Pool 实现（协程池）
  - [ ] 从 BoundedBuffer 消费数据
  - [ ] JSON 序列化
  - [ ] HTTP POST 发送
  - [ ] 重试机制（最大 3 次）
  - [ ] 失败丢弃策略
  - [ ] 优雅关闭

**关键代码**:
```go
func (hp *HTTPProducer) worker(id int) {
    for {
        data, ok := hp.buffer.Pop(hp.ctx)
        if !ok {
            return
        }
        
        jsonData, _ := json.Marshal(data)
        
        // 重试逻辑
        for retry := 0; retry < hp.maxRetries; retry++ {
            if err := hp.sendHTTP(jsonData); err == nil {
                hp.stats.RecordConsumed()
                break
            }
            time.Sleep(hp.retryDelay)
        }
    }
}
```

#### 🔲 2.3 Stats Monitor 模块
- [ ] `internal/stats/monitor.go`
  - [ ] 生产/消费计数
  - [ ] 丢弃计数
  - [ ] 延迟统计（滑动窗口）
  - [ ] 速率计算（条/秒）
  - [ ] 定期日志上报
  - [ ] 线程安全

#### 🔲 2.4 Resource Manager 模块
- [ ] `internal/resource/manager.go`
  - [ ] 单例模式实现
  - [ ] Kafka Consumer 初始化
  - [ ] Kafka Producer 初始化（预留）
  - [ ] MySQL Client 初始化（预留）
  - [ ] ClickHouse Client 初始化（预留）
  - [ ] Redis Client 初始化（预留）
  - [ ] 统一关闭逻辑

#### 🔲 2.5 主程序集成
- [ ] `cmd/kafka2ds/main.go`
  - [ ] 加载配置
  - [ ] 初始化日志
  - [ ] 初始化 Resource Manager
  - [ ] 创建 BoundedBuffer
  - [ ] 创建 Stats Monitor
  - [ ] 启动 Kafka Consumer
  - [ ] 启动 HTTP Producer
  - [ ] 启动 Stats Reporter
  - [ ] 信号处理（SIGINT/SIGTERM）
  - [ ] 优雅关闭流程

**关键代码**:
```go
func main() {
    cfg := configs.GetInstance_Kafka2Ds("./configs/config_kafka2ds.json")
    
    rm := resource.GetResourceManager()
    rm.Initialize(cfg)
    
    buffer := buffer.NewBoundedBuffer(10000)
    stats := stats.NewStats()
    
    kafkaCons, _ := consumer.NewKafkaConsumer(cfg, buffer, stats)
    httpProd, _ := producer.NewHTTPProducer(cfg, buffer, stats)
    
    kafkaCons.Start()
    httpProd.Start()
    
    go stats.Report(context.Background(), 10*time.Second)
    
    // 等待信号
    sig := make(chan os.Signal, 1)
    signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
    <-sig
    
    // 优雅关闭
    httpProd.Stop()
    kafkaCons.Stop()
    buffer.Close()
    rm.Close()
}
```

**交付物**:
- 🔲 Kafka Consumer 可正常消费消息
- 🔲 HTTP Producer 可正常发送数据
- 🔲 Stats Monitor 实时上报统计
- 🔲 主程序可运行

**验收标准**:
- 端到端消息流转正常
- 背压场景下正常工作（生产 > 消费）
- 丢弃策略正确（FIFO）
- 无内存泄漏
- 优雅关闭无数据丢失（缓冲区清空）

---

## Phase 3: 测试与优化（第 4 周）

### 目标
完成单元测试、集成测试、压力测试，优化性能

### 任务清单

#### 🔲 3.1 单元测试
- [ ] `internal/buffer/bounded_buffer_test.go`
  - [ ] 基础功能测试（Push/Pop）
  - [ ] 丢弃策略测试（核心）
  - [ ] 并发安全测试
  - [ ] Close 测试
  - [ ] Context 取消测试
  - [ ] 性能基准测试
  - **目标覆盖率**: ≥ 90%

- [ ] `internal/consumer/kafka_consumer_test.go`
  - [ ] 配置校验测试
  - [ ] 消息解析测试（Mock）
  - **目标覆盖率**: ≥ 70%

- [ ] `internal/producer/http_producer_test.go`
  - [ ] 基础发送测试（Mock Server）
  - [ ] 重试机制测试
  - [ ] 超时测试
  - [ ] 错误处理测试
  - **目标覆盖率**: ≥ 70%

- [ ] `internal/stats/monitor_test.go`
  - [ ] 统计准确性测试
  - [ ] 并发安全测试
  - **目标覆盖率**: ≥ 80%

#### 🔲 3.2 集成测试
- [ ] `tests/integration/e2e_test.go`
  - [ ] Kafka → Buffer → HTTP 全链路测试
  - [ ] 需要 Kafka 环境

- [ ] `tests/integration/backpressure_test.go`
  - [ ] 背压场景测试（生产 > 消费）
  - [ ] 验证丢弃策略

#### 🔲 3.3 压力测试
- [ ] `tests/stress/buffer_stress_test.go`
  - [ ] 吞吐量基准测试
  - [ ] 延迟基准测试

- [ ] `tests/stress/e2e_stress_test.go`
  - [ ] 持续负载测试（10 万条消息）
  - [ ] 高并发场景

#### 🔲 3.4 性能优化
- [ ] 分析性能瓶颈（pprof）
- [ ] 优化内存分配（sync.Pool）
- [ ] 优化锁竞争（RWMutex → Atomic）
- [ ] 优化 GC 压力（对象复用）

**优化方向**:
```go
// 使用 sync.Pool 复用对象
var messagePool = sync.Pool{
    New: func() interface{} {
        return &model.RealMqttPrder01{}
    },
}

// 从池中获取
msg := messagePool.Get().(*model.RealMqttPrder01)
// 使用后归还
defer messagePool.Put(msg)
```

#### 🔲 3.5 代码审查
- [ ] 代码规范检查（gofmt, govet）
- [ ] 静态分析（staticcheck）
- [ ] 安全审计（gosec）
- [ ] 文档完整性检查

**交付物**:
- 🔲 单元测试覆盖率报告
- 🔲 集成测试通过报告
- 🔲 压力测试报告
- 🔲 性能优化报告

**验收标准**:
- 单元测试覆盖率达标
- 所有测试用例通过
- 无严重性能瓶颈
- 无安全漏洞

---

## Phase 4: 部署上线（第 5 周）

### 目标
完成部署配置、监控集成、文档完善，正式上线

### 任务清单

#### 🔲 4.1 部署配置
- [ ] 编写 Dockerfile
- [ ] 编写 docker-compose.yml
- [ ] 编写 Kubernetes 部署文件（可选）
- [ ] 编写 systemd 服务文件

**Dockerfile 示例**:
```dockerfile
FROM golang:1.21-alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o msgfwdsvr ./cmd/kafka2ds

FROM alpine:latest
RUN apk --no-cache add ca-certificates
WORKDIR /root/
COPY --from=builder /app/msgfwdsvr .
COPY --from=builder /app/configs ./configs
CMD ["./msgfwdsvr"]
```

#### 🔲 4.2 监控集成
- [ ] 集成 Prometheus Metrics（可选）
- [ ] 配置 Grafana 仪表盘
- [ ] 配置告警规则

**Metrics 示例**:
```go
var (
    producedCounter = prometheus.NewCounter(
        prometheus.CounterOpts{
            Name: "kafka_produced_total",
            Help: "Total messages produced from Kafka",
        },
    )
    
    bufferGauge = prometheus.NewGauge(
        prometheus.GaugeOpts{
            Name: "buffer_size",
            Help: "Current buffer size",
        },
    )
)
```

#### 🔲 4.3 日志规范
- [ ] 统一日志格式（JSON）
- [ ] 配置日志级别
- [ ] 日志轮转配置

#### 🔲 4.4 运维文档
- [ ] 部署手册
- [ ] 配置说明
- [ ] 故障排查指南
- [ ] 性能调优指南

#### 🔲 4.5 上线检查清单
- [ ] 生产环境配置确认
- [ ] Kafka 连接测试
- [ ] HTTP 目标地址测试
- [ ] 监控告警测试
- [ ] 回滚方案准备

**交付物**:
- 🔲 可运行的 Docker 镜像
- 🔲 部署脚本
- 🔲 监控仪表盘
- 🔲 运维文档

**验收标准**:
- 生产环境部署成功
- 监控告警正常
- 连续运行 24 小时无故障
- 性能指标达标

---

## 里程碑

| 阶段 | 里程碑 | 预计日期 | 状态 |
|------|--------|----------|------|
| Phase 1 | 设计文档完成 | 第 1 周末 | ✅ |
| Phase 1 | BoundedBuffer 实现完成 | 第 1 周末 | 🔲 |
| Phase 2 | Kafka Consumer 完成 | 第 2 周末 | 🔲 |
| Phase 2 | HTTP Producer 完成 | 第 3 周中 | 🔲 |
| Phase 2 | 端到端联调通过 | 第 3 周末 | 🔲 |
| Phase 3 | 单元测试完成 | 第 4 周初 | 🔲 |
| Phase 3 | 压力测试完成 | 第 4 周中 | 🔲 |
| Phase 3 | 性能优化完成 | 第 4 周末 | 🔲 |
| Phase 4 | 部署配置完成 | 第 5 周初 | 🔲 |
| Phase 4 | 正式上线 | 第 5 周末 | 🔲 |

---

## 风险管理

### 技术风险

| 风险 | 影响 | 概率 | 应对措施 |
|------|------|------|----------|
| Kafka 连接不稳定 | 高 | 中 | 增加重试机制、断线重连 |
| HTTP 目标不可用 | 高 | 中 | 重试 + 丢弃、告警通知 |
| 内存泄漏 | 高 | 低 | pprof 监控、压力测试 |
| 性能不达标 | 中 | 低 | 性能优化、增加 Worker |

### 进度风险

| 风险 | 影响 | 概率 | 应对措施 |
|------|------|------|----------|
| Kafka 环境未就绪 | 高 | 中 | 使用 Mock 先行开发 |
| 需求变更 | 中 | 中 | 保持沟通、快速响应 |
| 人员变动 | 中 | 低 | 文档完善、知识共享 |

---

## 资源需求

### 人力资源
- 软件架构师：1 人（设计文档）✅
- 程序员：1-2 人（代码实现）
- 测试工程师：1 人（测试验证）
- 运维工程师：1 人（部署上线）

### 环境资源
- Kafka 集群：1 套（开发/测试/生产）
- HTTP 测试服务器：1 台
- 监控服务器：1 台（Prometheus + Grafana）

---

## 成功标准

### 功能标准
- ✅ Kafka 消息正常消费
- ✅ HTTP POST 正常发送
- ✅ 背压场景正常工作
- ✅ 丢弃策略正确（FIFO）

### 性能标准
- 吞吐量：≥ 10000 条/秒
- 延迟：P99 < 100ms
- 可用性：≥ 99.9%
- 内存占用：< 500MB

### 质量标准
- 单元测试覆盖率：≥ 80%
- 无严重 Bug
- 无安全漏洞
- 文档完整

---

## 后续扩展

### 短期（1-3 个月）
- [ ] 支持批量 HTTP 发送
- [ ] 支持 Kafka Producer 备份
- [ ] 集成 MySQL 存储
- [ ] 集成 ClickHouse 分析

### 中期（3-6 个月）
- [ ] 支持动态配置热更新
- [ ] 支持多 HTTP 目标负载均衡
- [ ] 支持消息过滤/转换
- [ ] 集成 Redis 缓存

### 长期（6-12 个月）
- [ ] 支持插件化架构
- [ ] 支持 Web 管理界面
- [ ] 支持分布式部署
- [ ] 支持自动扩缩容

---

## 附录

### A. 关键配置项

```json
{
    "kafka_consumer": {
        "bootstrap.servers": "8.152.98.108:9094",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": false
    },
    "kafka_consumer.topic": "quote.v2",
    "kafka_consumer.partition_num": 10,   // ⚠️ 消费者分区数（10 个分区）
    "http_producer": "http://39.105.213.155:19083",
    "worker.num": 12,
    "log": {
        "level": "DEBUG"
    }
}
```

**⚠️ 配置项说明**：
- `kafka_consumer.partition_num` = 10 → 消费者需要从 10 个分区消费数据
- `kafka_producer.partition_num` = 10 → 备用生产者配置，**与消费者无关**

### B. 关键性能指标

| 指标 | 目标值 | 监控方式 |
|------|--------|----------|
| 生产速率 | ≥ 10000 条/秒 | Stats Monitor |
| 消费速率 | ≥ 5000 条/秒 | Stats Monitor |
| 缓冲区使用率 | < 80% | Stats Monitor |
| HTTP 成功率 | ≥ 99% | Stats Monitor |
| 平均延迟 | < 50ms | Stats Monitor |
| P99 延迟 | < 100ms | Stats Monitor |

### C. 联系方式

- 项目经理：待定
- 软件架构师：当前会话
- 开发团队：待定

---

**最后更新**: 2026-03-06
**版本**: v1.0
