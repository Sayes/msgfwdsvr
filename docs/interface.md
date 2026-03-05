# 接口定义文档 (interface.md)

## 1. 模块间接口

### 1.1 Kafka Consumer 接口

**包路径**: `internal/consumer/kafka_consumer.go`

```go
// IKafkaConsumer Kafka 消费者接口
type IKafkaConsumer interface {
    // Start 启动消费者
    Start() error
    
    // Stop 停止消费者（优雅关闭）
    Stop()
    
    // IsRunning 是否正在运行
    IsRunning() bool
    
    // GetStats 获取统计信息
    GetStats() *ConsumerStats
}

// ConsumerStats 消费者统计
type ConsumerStats struct {
    MessageCount   int64   `json:"message_count"`   // 消费消息数
    ErrorCount     int64   `json:"error_count"`     // 错误数
    Rate           float64 `json:"rate"`            // 消费速率（条/秒）
    LastMessageTime time.Time `json:"last_message_time"`
}
```

**使用示例**:
```go
consumer, err := NewKafkaConsumer(cfg, buffer, stats)
if err != nil {
    log.Fatal(err)
}
if err := consumer.Start(); err != nil {
    log.Fatal(err)
}
defer consumer.Stop()
```

---

### 1.2 HTTP Producer 接口

**包路径**: `internal/producer/http_producer.go`

```go
// IHTTPProducer HTTP 生产者接口
type IHTTPProducer interface {
    // Start 启动生产者
    Start() error
    
    // Stop 停止生产者（优雅关闭）
    Stop()
    
    // IsRunning 是否正在运行
    IsRunning() bool
    
    // GetStats 获取统计信息
    GetStats() *ProducerStats
}

// ProducerStats 生产者统计
type ProducerStats struct {
    SentCount      int64   `json:"sent_count"`      // 发送成功数
    FailedCount    int64   `json:"failed_count"`    // 发送失败数
    RetryCount     int64   `json:"retry_count"`     // 重试次数
    Rate           float64 `json:"rate"`            // 发送速率（条/秒）
    AvgLatency     float64 `json:"avg_latency"`     // 平均延迟（ms）
}
```

**使用示例**:
```go
producer, err := NewHTTPProducer(cfg, buffer, stats)
if err != nil {
    log.Fatal(err)
}
if err := producer.Start(); err != nil {
    log.Fatal(err)
}
defer producer.Stop()
```

---

### 1.3 Bounded Buffer 接口

**包路径**: `internal/buffer/bounded_buffer.go`

```go
// IBoundedBuffer 有界缓冲区接口
type IBoundedBuffer interface {
    // Push 入队（满时自动丢弃最旧数据）
    // 返回：是否成功（false 表示缓冲区已关闭）
    Push(data *model.RealMqttPrder01) bool
    
    // Pop 出队（阻塞式，支持 context 取消）
    // 返回：数据，是否成功（false 表示缓冲区已关闭且无数据）
    Pop(ctx context.Context) (*model.RealMqttPrder01, bool)
    
    // TryPop 非阻塞出队
    TryPop() (*model.RealMqttPrder01, bool)
    
    // Len 当前元素数量
    Len() int
    
    // Capacity 缓冲区容量
    Capacity() int
    
    // Close 关闭缓冲区
    Close()
    
    // IsClosed 是否已关闭
    IsClosed() bool
}
```

**使用示例**:
```go
// 生产者视角
buffer := NewBoundedBuffer(10000)
msg := &model.RealMqttPrder01{...}
if !buffer.Push(msg) {
    log.Warn("缓冲区已关闭，消息丢弃")
}

// 消费者视角
ctx := context.Background()
msg, ok := buffer.Pop(ctx)
if !ok {
    return // 缓冲区已关闭
}
// 处理 msg...
```

---

### 1.4 Stats Monitor 接口

**包路径**: `internal/stats/monitor.go`

```go
// IStatsMonitor 统计监控接口
type IStatsMonitor interface {
    // RecordProduced 记录生产一条消息
    RecordProduced()
    
    // RecordDropped 记录丢弃一条消息
    RecordDropped()
    
    // RecordConsumed 记录消费一条消息
    RecordConsumed(timestamp int64)
    
    // RecordFailed 记录消费失败
    RecordFailed()
    
    // RecordError 记录错误
    RecordError(err error)
    
    // GetSnapshot 获取统计快照
    GetSnapshot(bufferSize int) StatsSnapshot
    
    // Report 定期上报统计
    Report(ctx context.Context, interval time.Duration)
}

// StatsSnapshot 统计快照
type StatsSnapshot struct {
    // 生产者统计
    ProducedCount int64   `json:"produced_count"`
    DroppedCount  int64   `json:"dropped_count"`
    ProduceRate   float64 `json:"produce_rate"`
    
    // 消费者统计
    ConsumedCount int64   `json:"consumed_count"`
    FailedCount   int64   `json:"failed_count"`
    ConsumeRate   float64 `json:"consume_rate"`
    AvgLatency    float64 `json:"avg_latency"`
    
    // 缓冲区状态
    BufferSize    int     `json:"buffer_size"`
    BufferCapacity int    `json:"buffer_capacity"`
    BufferUsage   float64 `json:"buffer_usage"` // 使用率百分比
    
    // 时间戳
    Timestamp     time.Time `json:"timestamp"`
}
```

---

### 1.5 Resource Manager 接口

**包路径**: `internal/resource/manager.go`

```go
// IResourceManager 资源管理器接口
type IResourceManager interface {
    // Initialize 初始化所有资源
    Initialize(cfg *configs.ConfigKafka2Ds) error
    
    // GetKafkaConsumer 获取 Kafka 消费者
    GetKafkaConsumer() (*kafka.Consumer, error)
    
    // GetKafkaProducer 获取 Kafka 生产者
    GetKafkaProducer() (*kafka.Producer, error)
    
    // GetMySQLClient 获取 MySQL 客户端
    GetMySQLClient() (*sqlx.DB, error)
    
    // GetClickHouseClient 获取 ClickHouse 客户端
    GetClickHouseClient() (*sql.DB, error)
    
    // GetRedisClient 获取 Redis 客户端
    GetRedisClient() (*redis.Client, error)
    
    // Close 关闭所有资源
    Close() error
    
    // IsInitialized 是否已初始化
    IsInitialized() bool
}
```

---

## 2. 数据结构接口

### 2.1 消息数据结构

**来源**: `internal/model/stock_real_prder01_mqtt.pb.go`

```go
// RealMqttPrder01 股票实时行情数据（protoc 生成，禁止修改）
type RealMqttPrder01 struct {
    Label       string    `json:"label"`
    Name        string    `json:"name"`
    Time        int64     `json:"time"`
    Open        float64   `json:"open"`
    High        float64   `json:"high"`
    Low         float64   `json:"low"`
    Close       float64   `json:"close"`
    Volume      float64   `json:"volume"`
    Amount      float64   `json:"amount"`
    InVol       float64   `json:"in_vol"`
    Pricesell   []float64 `json:"pricesell"`
    Volsell     []float64 `json:"volsell"`
    VsellCha    []float64 `json:"vsell_cha"`
    Pricebuy    []float64 `json:"pricebuy"`
    Volbuy      []float64 `json:"volbuy"`
    VbuyCha     []float64 `json:"vbuy_cha"`
    IsBuy       int64     `json:"is_buy"`
    Nowv        float64   `json:"nowv"`
    Nowa        float64   `json:"nowa"`
    Change      float64   `json:"change"`
    WeiBi       float64   `json:"wei_bi"`
    LiangBi     float64   `json:"liang_bi"`
    Last        float64   `json:"last"`
    LimitUp     float64   `json:"limit_up"`
    LimitDown   float64   `json:"limit_down"`
    IsIndex     int64     `json:"is_index"`
    IsDaPan     int64     `json:"is_dapan"`
    IsStock     int64     `json:"is_stock"`
}
```

**序列化接口**:
```go
// Protobuf 序列化
func (m *RealMqttPrder01) Marshal() ([]byte, error)
func (m *RealMqttPrder01) Unmarshal(data []byte) error

// JSON 序列化（用于 HTTP 传输）
func (m *RealMqttPrder01) ToJSON() ([]byte, error)
func (m *RealMqttPrder01) FromJSON(data []byte) error
```

---

### 2.2 配置结构接口

**来源**: `configs/config_kafka2ds.go`

```go
// ConfigKafka2Ds 配置结构
type ConfigKafka2Ds struct {
    MySqlReader                MySqlCfg        `json:"mysql_reader"`
    ClickHouseReader           ClickHouseCfg   `json:"clickhouse_reader"`
    RedisClusterWriter         RedisClusterCfg `json:"rediscluster_writer"`
    KafkaConfigConsumer        kafka.ConfigMap `json:"kafka_consumer"`
    KafkaTopic_Consumer        string          `json:"kafka_consumer.topic"`
    KafkaPartitionNum_Consumer int             `json:"kafka_consumer.partition_num"`
    KafkaConfigProducer        kafka.ConfigMap `json:"kafka_producer"`
    KafkaTopic_Producer        string          `json:"kafka_producer.topic"`
    KafkaPartitionNum_Producer int             `json:"kafka_producer.partition_num"`
    Http_Producer              string          `json:"http_producer"`
    WorkerNum                  int             `json:"worker.num"`
    AvgsDayCnt                 int             `json:"avgs_day_cnt"`
    Log                        struct {
        Level string `json:"level"`
    } `json:"log"`
    CfgPath string
}

// IConfig 配置接口
type IConfig interface {
    // GetKafkaConsumerConfig 获取 Kafka 消费者配置
    GetKafkaConsumerConfig() *kafka.ConfigMap
    
    // GetKafkaProducerConfig 获取 Kafka 生产者配置
    GetKafkaProducerConfig() *kafka.ConfigMap
    
    // GetHTTPProducerURL 获取 HTTP 生产者 URL
    GetHTTPProducerURL() string
    
    // GetWorkerNum 获取工作协程数
    GetWorkerNum() int
    
    // GetLogLevel 获取日志级别
    GetLogLevel() string
}
```

---

## 3. HTTP 接口定义

### 3.1 外部接口（本系统作为客户端）

**目标**: 向配置的 HTTP 地址发送 POST 请求

**请求格式**:
```http
POST {http_producer} HTTP/1.1
Content-Type: application/json
Content-Length: {length}

{
    "label": "string",
    "name": "string",
    "time": 1234567890,
    "open": 10.5,
    "high": 11.0,
    "low": 10.3,
    "close": 10.8,
    "volume": 10000,
    "amount": 108000,
    "in_vol": 5000,
    "pricesell": [10.9, 11.0, 11.1, 11.2, 11.3],
    "volsell": [1000, 2000, 3000, 4000, 5000],
    "vsell_cha": [-100, -200, -300, -400, -500],
    "pricebuy": [10.8, 10.7, 10.6, 10.5, 10.4],
    "volbuy": [1000, 2000, 3000, 4000, 5000],
    "vbuy_cha": [100, 200, 300, 400, 500],
    "is_buy": 1,
    "nowv": 0.05,
    "nowa": 1000,
    "change": 0.03,
    "wei_bi": 0.02,
    "liang_bi": 1.5,
    "last": 10.8,
    "limit_up": 11.5,
    "limit_down": 9.5,
    "is_index": 0,
    "is_dapan": 0,
    "is_stock": 1
}
```

**响应格式**:
```http
HTTP/1.1 200 OK
Content-Type: application/json

{
    "code": 0,
    "message": "success"
}
```

**错误处理**:
- 状态码 2xx: 成功
- 状态码 4xx/5xx: 失败，记录错误并重试
- 超时: 重试，达到最大重试次数后丢弃

---

### 3.2 内部接口（模块间通信）

#### 3.2.1 生产者 → 缓冲区

```go
// 接口方法
buffer.Push(data *model.RealMqttPrder01) bool

// 成功：返回 true
// 失败：返回 false（缓冲区已关闭）
```

#### 3.2.2 缓冲区 → 消费者

```go
// 接口方法（阻塞式）
data, ok := buffer.Pop(ctx context.Context)

// 成功：data != nil, ok = true
// 失败：ok = false（缓冲区已关闭且无数据）
```

---

## 4. Kafka 接口定义

### 4.1 Consumer 配置项

从 `config_kafka2ds.json` 读取：

```json
{
    "kafka_consumer": {
        "bootstrap.servers": "8.152.98.108:9094",
        "max.in.flight.requests.per.connection": "10",
        "security.protocol": "SASL_PLAINTEXT",
        "sasl.mechanism": "PLAIN",
        "sasl.username": "cgkxu1",
        "sasl.password": "BhNf%[S$GM",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": false,
        "auto.commit.interval.ms": "1000",
        "client.id": "golang-consumer-kafka2ds"
    },
    "kafka_consumer.topic": "quote.v2",
    "kafka_consumer.partition_num": 10   // ⚠️ 消费者分区数（重要！）
}
```

**⚠️ 重要说明**：
- 消费者分区数从 **`kafka_consumer.partition_num`** 读取（当前为 10）
- **不要**使用 `kafka_producer.partition_num`，那是备用生产者的配置，与消费者无关

### 4.2 Consumer 接口

```go
// 订阅主题
consumer.SubscribeTopics(topics []string, rebalanceCb func(*kafka.Consumer, kafka.Event)) error

// 消费消息
event := consumer.Poll(timeoutMs int)

// 提交 offset
consumer.CommitMessage(message *kafka.Message) error

// 关闭消费者
consumer.Close()
```

---

## 5. 错误接口定义

### 5.1 错误类型

```go
// 通用错误
var (
    ErrBufferClosed      = errors.New("buffer is closed")
    ErrInvalidConfig     = errors.New("invalid configuration")
    ErrResourceNotInit   = errors.New("resource not initialized")
    ErrContextCancelled  = errors.New("context cancelled")
)

// Kafka 相关错误
var (
    ErrKafkaConsumeFailed = errors.New("kafka consume failed")
    ErrKafkaCommitFailed  = errors.New("kafka commit failed")
    ErrKafkaNotConnected  = errors.New("kafka not connected")
)

// HTTP 相关错误
var (
    ErrHTTPSendFailed     = errors.New("http send failed")
    ErrHTTPTimeout        = errors.New("http timeout")
    ErrHTTPInvalidResponse = errors.New("http invalid response")
)
```

### 5.2 错误包装接口

```go
// ProcessingError 处理错误（带上下文）
type ProcessingError struct {
    Op        string      // 操作类型
    Err       error       // 原始错误
    Timestamp time.Time   // 错误时间
    Data      interface{} // 相关数据
}

func (e *ProcessingError) Error() string
func (e *ProcessingError) Unwrap() error
```

---

## 6. 生命周期接口

### 6.1 启动顺序

```
1. Load Config
       ↓
2. Init Logger
       ↓
3. Init Resource Manager
       ↓
4. Create Bounded Buffer
       ↓
5. Create Stats Monitor
       ↓
6. Start Kafka Consumer
       ↓
7. Start HTTP Producer
       ↓
8. Start Stats Reporter
       ↓
9. Wait for Signal
```

### 6.2 关闭顺序

```
1. Receive Signal (SIGINT/SIGTERM)
       ↓
2. Stop HTTP Producer (停止消费)
       ↓
3. Stop Kafka Consumer (停止生产)
       ↓
4. Close Bounded Buffer
       ↓
5. Stop Stats Reporter
       ↓
6. Close Resource Manager
       ↓
7. Exit
```

### 6.3 优雅关闭接口

```go
// GracefulShutdown 优雅关闭接口
type GracefulShutdown interface {
    // Stop 停止服务
    Stop()
    
    // Wait 等待所有协程结束
    Wait()
    
    // IsStopped 是否已停止
    IsStopped() bool
}
```

---

## 7. 配置接口

### 7.1 配置加载

```go
// IConfigLoader 配置加载接口
type IConfigLoader interface {
    // Load 从文件加载配置
    Load(path string) (*ConfigKafka2Ds, error)
    
    // Reload 重新加载配置（热更新）
    Reload() error
    
    // Validate 校验配置
    Validate() error
}
```

### 7.2 配置项说明

| 配置项 | 类型 | 必填 | 说明 | 默认值 |
|--------|------|------|------|--------|
| `kafka_consumer.bootstrap.servers` | string | 是 | Kafka 服务器地址 | - |
| `kafka_consumer.topic` | string | 是 | 消费主题 | - |
| `kafka_consumer.partition_num` | int | 是 | 分区数 | - |
| `http_producer` | string | 是 | HTTP 目标 URL | - |
| `worker.num` | int | 否 | HTTP 工作协程数 | 12 |
| `log.level` | string | 否 | 日志级别 | INFO |

---

## 8. 监控接口（预留）

### 8.1 Prometheus Metrics

```go
// 定义指标
var (
    producedCounter = prometheus.NewCounter(
        prometheus.CounterOpts{
            Name: "kafka_produced_total",
            Help: "Total number of messages produced from Kafka",
        },
    )
    
    consumedCounter = prometheus.NewCounter(
        prometheus.CounterOpts{
            Name: "http_consumed_total",
            Help: "Total number of messages consumed via HTTP",
        },
    )
    
    droppedCounter = prometheus.NewCounter(
        prometheus.CounterOpts{
            Name: "buffer_dropped_total",
            Help: "Total number of messages dropped from buffer",
        },
    )
    
    bufferSizeGauge = prometheus.NewGauge(
        prometheus.GaugeOpts{
            Name: "buffer_size",
            Help: "Current buffer size",
        },
    )
    
    latencyHistogram = prometheus.NewHistogram(
        prometheus.HistogramOpts{
            Name:    "consume_latency_seconds",
            Help:    "Latency of message consumption",
            Buckets: prometheus.DefBuckets,
        },
    )
)
```

---

## 9. 接口使用示例

### 9.1 完整使用流程

```go
package main

import (
    "context"
    "log"
    "os"
    "os/signal"
    "syscall"
    
    "cegustock.com/msgfwdsvr/configs"
    "cegustock.com/msgfwdsvr/internal/buffer"
    "cegustock.com/msgfwdsvr/internal/consumer"
    "cegustock.com/msgfwdsvr/internal/producer"
    "cegustock.com/msgfwdsvr/internal/stats"
    "cegustock.com/msgfwdsvr/internal/resource"
)

func main() {
    // 1. 加载配置
    cfg := configs.GetInstance_Kafka2Ds("./configs/config_kafka2ds.json")
    
    // 2. 初始化资源管理器
    rm := resource.GetResourceManager()
    if err := rm.Initialize(cfg); err != nil {
        log.Fatalf("初始化资源失败：%v", err)
    }
    
    // 3. 创建缓冲区
    buf := buffer.NewBoundedBuffer(10000)
    
    // 4. 创建统计
    st := stats.NewStats()
    
    // 5. 创建并启动消费者
    kafkaCons, err := consumer.NewKafkaConsumer(cfg, buf, st)
    if err != nil {
        log.Fatalf("创建 Kafka 消费者失败：%v", err)
    }
    if err := kafkaCons.Start(); err != nil {
        log.Fatalf("启动 Kafka 消费者失败：%v", err)
    }
    
    // 6. 创建并启动生产者
    httpProd, err := producer.NewHTTPProducer(cfg, buf, st)
    if err != nil {
        log.Fatalf("创建 HTTP 生产者失败：%v", err)
    }
    if err := httpProd.Start(); err != nil {
        log.Fatalf("启动 HTTP 生产者失败：%v", err)
    }
    
    // 7. 启动统计上报
    ctx, cancel := context.WithCancel(context.Background())
    go st.Report(ctx, 10*time.Second)
    
    // 8. 等待退出信号
    sigChan := make(chan os.Signal, 1)
    signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
    <-sigChan
    
    log.Println("收到退出信号，开始优雅关闭...")
    
    // 9. 优雅关闭
    cancel()
    httpProd.Stop()
    kafkaCons.Stop()
    buf.Close()
    rm.Close()
    
    log.Println("已安全退出")
}
```

---

## 10. 接口设计原则

1. **接口隔离**: 每个模块定义清晰的接口，避免循环依赖
2. **依赖倒置**: 高层模块不依赖低层模块，都依赖抽象接口
3. **单一职责**: 每个接口只负责一种职责
4. **可测试性**: 接口便于 Mock 和单元测试
5. **扩展性**: 预留扩展点（如 MySQL/ClickHouse/Redis）
