# 数据结构设计文档 (struct.md)

## 1. 核心数据结构

### 1.1 消息数据模型

**来源**: `internal/model/stock_real_prder01_mqtt.pb.go` (protoc 生成，禁止修改)

```go
type RealMqttPrder01 struct {
    // 基本信息
    Label  string `protobuf:"bytes,1,opt,name=label,proto3" json:"label,omitempty"`
    Name   string `protobuf:"bytes,2,opt,name=name,proto3" json:"name,omitempty"`       // 股票名称
    Time   int64  `protobuf:"varint,3,opt,name=time,proto3" json:"time,omitempty"`      // 时间戳（秒级）
    
    // 价格数据
    Open   float64 `protobuf:"fixed64,4,opt,name=open,proto3" json:"open,omitempty"`     // 开盘价
    High   float64 `protobuf:"fixed64,5,opt,name=high,proto3" json:"high,omitempty"`     // 最高价
    Low    float64 `protobuf:"fixed64,6,opt,name=low,proto3" json:"low,omitempty"`       // 最低价
    Close  float64 `protobuf:"fixed64,7,opt,name=close,proto3" json:"close,omitempty"`   // 收盘价
    Last   float64 `protobuf:"fixed64,23,opt,name=last,proto3" json:"last,omitempty"`    // 上一笔成交价
    
    // 成交量数据
    Volume float64 `protobuf:"fixed64,8,opt,name=volume,proto3" json:"volume,omitempty"` // 成交量（总手数）
    Amount float64 `protobuf:"fixed64,9,opt,name=amount,proto3" json:"amount,omitempty"` // 成交额（万元）
    InVol  float64 `protobuf:"fixed64,10,opt,name=inVol,proto3" json:"inVol,omitempty"`  // 内盘量
    
    // 五档盘口 - 卖盘
    Pricesell []float64 `protobuf:"fixed64,11,rep,packed,name=pricesell,proto3" json:"pricesell,omitempty"`
    Volsell   []float64 `protobuf:"fixed64,12,rep,packed,name=volsell,proto3" json:"volsell,omitempty"`
    VsellCha  []float64 `protobuf:"fixed64,13,rep,packed,name=vsellCha,proto3" json:"vsellCha,omitempty"`
    
    // 五档盘口 - 买盘
    Pricebuy  []float64 `protobuf:"fixed64,14,rep,packed,name=pricebuy,proto3" json:"pricebuy,omitempty"`
    Volbuy    []float64 `protobuf:"fixed64,15,rep,packed,name=volbuy,proto3" json:"volbuy,omitempty"`
    VbuyCha   []float64 `protobuf:"fixed64,16,rep,packed,name=vbuyCha,proto3" json:"vbuyCha,omitempty"`
    
    // 指标数据
    IsBuy      int64   `protobuf:"varint,17,opt,name=isBuy,proto3" json:"isBuy,omitempty"`
    Nowv       float64 `protobuf:"fixed64,18,opt,name=nowv,proto3" json:"nowv,omitempty"`
    Nowa       float64 `protobuf:"fixed64,19,opt,name=nowa,proto3" json:"nowa,omitempty"`
    Change     float64 `protobuf:"fixed64,20,opt,name=change,proto3" json:"change,omitempty"`
    WeiBi      float64 `protobuf:"fixed64,21,opt,name=weiBi,proto3" json:"weiBi,omitempty"`
    LiangBi    float64 `protobuf:"fixed64,22,opt,name=liangBi,proto3" json:"liangBi,omitempty"`
    LimitUp    float64 `protobuf:"fixed64,24,opt,name=limitUp,proto3" json:"limitUp,omitempty"`
    LimitDown  float64 `protobuf:"fixed64,25,opt,name=limitDown,proto3" json:"limitDown,omitempty"`
    
    // 类型标识
    IsIndex    int64   `protobuf:"varint,26,opt,name=isIndex,proto3" json:"isIndex,omitempty"`
    IsDaPan    int64   `protobuf:"varint,27,opt,name=isDaPan,proto3" json:"isDaPan,omitempty"`
    IsStock    int64   `protobuf:"varint,28,opt,name=isStock,proto3" json:"isStock,omitempty"`
}
```

### 1.2 配置结构

**来源**: `configs/config_kafka2ds.go`

```go
type ConfigKafka2Ds struct {
    MySqlReader                MySqlCfg        `json:"mysql_reader"`
    ClickHouseReader           ClickHouseCfg   `json:"clickhouse_reader"`
    RedisClusterWriter         RedisClusterCfg `json:"rediscluster_writer"`
    
    // Kafka Consumer 配置
    KafkaConfigConsumer        kafka.ConfigMap `json:"kafka_consumer"`
    KafkaTopic_Consumer        string          `json:"kafka_consumer.topic"`
    KafkaPartitionNum_Consumer int             `json:"kafka_consumer.partition_num"`  // ⚠️ 消费者分区数
    
    // Kafka Producer 配置（备用，当前项目未使用）
    KafkaConfigProducer        kafka.ConfigMap `json:"kafka_producer"`
    KafkaTopic_Producer        string          `json:"kafka_producer.topic"`
    KafkaPartitionNum_Producer int             `json:"kafka_producer.partition_num"`  // ⚠️ 与消费者无关
    
    // HTTP Producer 配置
    Http_Producer              string          `json:"http_producer"`
    
    // 工作协程数
    WorkerNum                  int             `json:"worker.num"`
    
    // 日志配置
    Log                        struct {
        Level string `json:"level"`
    } `json:"log"`
    
    CfgPath string
}
```

---

## 2. 内部数据结构设计

### 2.1 有界缓冲区 (Bounded Buffer)

用于解决生产者 - 消费者速度不匹配问题，采用**环形队列**实现，支持 FIFO 丢弃策略。

```go
// BoundedBuffer 有界缓冲区，线程安全
// 当缓冲区满时，新数据入队会自动丢弃最旧的数据
type BoundedBuffer struct {
    data     []*model.RealMqttPrder01  // 环形队列存储
    head     int                       // 队首索引（出队位置）
    tail     int                       // 队尾索引（入队位置）
    size     int                       // 当前元素数量
    capacity int                       // 缓冲区容量
    mu       sync.RWMutex              // 读写锁
    cond     *sync.Cond                // 条件变量（消费者等待）
    closed   bool                      // 关闭标志
}

// BoundedBufferConfig 缓冲区配置
type BoundedBufferConfig struct {
    Capacity int `json:"capacity"`  // 缓冲区容量（建议值：10000）
}
```

**关键方法**:
```go
// Push 入队操作，缓冲区满时丢弃最旧数据
func (b *BoundedBuffer) Push(data *model.RealMqttPrder01) bool

// Pop 出队操作，阻塞式
func (b *BoundedBuffer) Pop(ctx context.Context) (*model.RealMqttPrder01, bool)

// TryPop 非阻塞出队
func (b *BoundedBuffer) TryPop() (*model.RealMqttPrder01, bool)

// Len 当前元素数量
func (b *BoundedBuffer) Len() int

// Close 关闭缓冲区
func (b *BoundedBuffer) Close()
```

### 2.2 消息包装器

用于在内部传递时附加元数据：

```go
// MessageWrapper 消息包装器
type MessageWrapper struct {
    Data      *model.RealMqttPrder01  // 原始数据
    Timestamp int64                   // 接收时间戳（毫秒级，用于监控延迟）
    Source    string                  // 数据来源标识（如：partition-0）
}
```

### 2.3 统计信息

用于监控生产者和消费者的处理速度：

```go
// Stats 运行时统计信息
type Stats struct {
    mu sync.RWMutex
    
    // 生产者统计
    ProducedCount    int64   `json:"produced_count"`     // 总生产消息数
    DroppedCount     int64   `json:"dropped_count"`      // 丢弃消息数
    ProduceRate      float64 `json:"produce_rate"`       // 生产速率（条/秒）
    
    // 消费者统计
    ConsumedCount    int64   `json:"consumed_count"`     // 总消费消息数
    FailedCount      int64   `json:"failed_count"`       // 失败消息数
    ConsumeRate      float64 `json:"consume_rate"`       // 消费速率（条/秒）
    AvgLatency       float64 `json:"avg_latency"`        // 平均延迟（毫秒）
    
    // 缓冲区状态
    BufferSize       int     `json:"buffer_size"`        // 当前缓冲区大小
    BufferCapacity   int     `json:"buffer_capacity"`    // 缓冲区容量
    
    // 时间戳
    LastUpdate       time.Time `json:"last_update"`
}
```

### 2.4 资源管理器

统一管理所有外部资源客户端的生命周期：

```go
// ResourceManager 资源管理器（单例）
type ResourceManager struct {
    mu           sync.RWMutex
    kafkaConsumer *kafka.Consumer
    kafkaProducer *kafka.Producer  // 备用
    mysqlClient   *sqlx.DB         // 预留
    clickhouseClient *sql.DB       // 预留
    redisClient   *redis.Client    // 预留
    config        *configs.ConfigKafka2Ds
    initialized   bool
}

// ResourceConfig 资源配置
type ResourceConfig struct {
    EnableMySQL      bool `json:"enable_mysql"`
    EnableClickHouse bool `json:"enable_clickhouse"`
    EnableRedis      bool `json:"enable_redis"`
    EnableKafka      bool `json:"enable_kafka"`
}
```

### 2.5 HTTP 请求配置

```go
// HTTPProducerConfig HTTP 生产者配置
type HTTPProducerConfig struct {
    URL            string        `json:"url"`             // 目标 URL
    Timeout        time.Duration `json:"timeout"`         // 请求超时（默认：5s）
    MaxRetries     int           `json:"max_retries"`     // 最大重试次数（默认：3）
    RetryDelay     time.Duration `json:"retry_delay"`     // 重试间隔（默认：100ms）
    BatchSize      int           `json:"batch_size"`      // 批量大小（默认：1，暂不启用）
    EnableCompression bool       `json:"enable_compression"` // 是否启用 gzip（默认：false）
}
```

---

## 3. 错误类型定义

```go
// 错误类型
var (
    ErrBufferClosed   = errors.New("bounded buffer is closed")
    ErrBufferFull     = errors.New("bounded buffer is full (should not happen with drop policy)")
    ErrInvalidConfig  = errors.New("invalid configuration")
    ErrResourceNotInit = errors.New("resource manager not initialized")
    ErrHTTPSendFailed = errors.New("failed to send HTTP request")
    ErrKafkaConsumeFailed = errors.New("failed to consume from Kafka")
)

// ProcessingError 处理错误（带上下文）
type ProcessingError struct {
    Op        string  // 操作类型："produce", "consume", "http_send"
    Err       error   // 原始错误
    Timestamp time.Time // 错误发生时间
    Data      interface{} // 相关数据（可选）
}

func (e *ProcessingError) Error() string {
    return fmt.Sprintf("%s: %v", e.Op, e.Err)
}
```

---

## 4. 常量定义

```go
const (
    // 默认缓冲区大小
    DefaultBufferCapacity = 10000
    
    // 默认 HTTP 超时时间
    DefaultHTTPTimeout = 5 * time.Second
    
    // 默认重试配置
    DefaultMaxRetries = 3
    DefaultRetryDelay = 100 * time.Millisecond
    
    // 统计上报间隔
    StatsReportInterval = 10 * time.Second
    
    // Kafka Consumer 配置
    DefaultKafkaPollTimeout = 100 * time.Millisecond
)
```

---

## 5. 数据流示意图

```
┌─────────────────────────────────────────────────────────────────┐
│                         Kafka Cluster                           │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐             │
│  │ Partition 0 │  │ Partition 1 │  │  ...        │             │
│  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘             │
└─────────┼────────────────┼────────────────┼────────────────────┘
          │                │                │
          ▼                ▼                ▼
┌─────────────────────────────────────────────────────────────────┐
│                    Kafka Consumer (多协程)                       │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐                      │
│  │ Worker 1 │  │ Worker 2 │  │  ...     │                      │
│  └────┬─────┘  └────┬─────┘  └────┬─────┘                      │
│       │             │             │                             │
│       └─────────────┼─────────────┘                             │
│                     ▼                                           │
│          ┌────────────────────┐                                 │
│          │  Bounded Buffer    │  ←── 容量固定，满时丢弃最旧      │
│          │  (环形队列)         │                                 │
│          └────────┬───────────┘                                 │
└───────────────────┼─────────────────────────────────────────────┘
                    │
                    ▼
┌─────────────────────────────────────────────────────────────────┐
│                    HTTP Producer (Worker Pool)                   │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐                      │
│  │ Worker 1 │  │ Worker 2 │  │  ...     │                      │
│  └────┬─────┘  └────┬─────┘  └────┬─────┘                      │
│       │             │             │                             │
│       └─────────────┼─────────────┘                             │
│                     ▼                                           │
│            ┌─────────────────┐                                  │
│            │  HTTP Client    │                                  │
│            └────────┬────────┘                                  │
└─────────────────────┼───────────────────────────────────────────┘
                      │
                      ▼
            ┌─────────────────┐
            │  Target Server  │
            │  (HTTP POST)    │
            └─────────────────┘
```

---

## 6. 设计要点总结

1. **禁止修改** `stock_real_prder01_mqtt.pb.go` - 这是 protoc 生成的文件
2. **禁止修改** `configs/` 目录下的配置文件 - 配置已就绪
3. **核心设计**：`BoundedBuffer` 采用环形队列 + FIFO 丢弃策略
4. **资源管理**：统一管理 Kafka/MySQL/ClickHouse/Redis 客户端，即使部分暂未使用
5. **可观测性**：通过 `Stats` 结构实时监控生产/消费速率和延迟
