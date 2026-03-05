# 功能模块设计文档 (function.md)

## 1. 模块划分总览

系统采用**生产者 - 消费者**架构，分为以下核心模块：

```
┌──────────────────────────────────────────────────────────────┐
│                        应用层                                │
│  ┌────────────────┐         ┌────────────────┐              │
│  │  Kafka Consumer │         │  HTTP Producer │              │
│  │   (生产者)      │         │   (消费者)      │              │
│  └────────┬───────┘         └────────┬───────┘              │
│           │                          │                       │
│           │    ┌────────────────┐    │                       │
│           └───▶│ Bounded Buffer │◀───┘                       │
│                │   (缓冲区)      │                            │
│                └────────────────┘                            │
├──────────────────────────────────────────────────────────────┤
│                        支撑层                                │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐       │
│  │  Resource    │  │    Stats     │  │     Log      │       │
│  │   Manager    │  │   Monitor    │  │   Manager    │       │
│  └──────────────┘  └──────────────┘  └──────────────┘       │
├──────────────────────────────────────────────────────────────┤
│                        配置层                                │
│  ┌──────────────────────────────────────────────────────┐   │
│  │              ConfigKafka2Ds (单例)                    │   │
│  └──────────────────────────────────────────────────────┘   │
└──────────────────────────────────────────────────────────────┘
```

---

## 2. 核心模块详细设计

### 2.1 Kafka Consumer 模块（生产者）

**职责**: 从 Kafka 消费股票行情数据，推送到有界缓冲区

**包路径**: `internal/consumer/kafka_consumer.go`

#### 2.1.1 核心结构

```go
// KafkaConsumer Kafka 消费者
type KafkaConsumer struct {
    config     *configs.ConfigKafka2Ds
    consumer   *kafka.Consumer
    buffer     *BoundedBuffer
    stats      *Stats
    topic      string
    partitions []int32
    workers    int
    ctx        context.Context
    cancel     context.CancelFunc
    wg         sync.WaitGroup
}

// ConsumerConfig 消费者配置
type ConsumerConfig struct {
    Topic       string        `json:"topic"`
    Partitions  []int32       `json:"partitions"`
    WorkerNum   int           `json:"worker_num"`
    PollTimeout time.Duration `json:"poll_timeout"`
}
```

#### 2.1.2 核心方法

```go
// NewKafkaConsumer 创建 Kafka 消费者
func NewKafkaConsumer(cfg *configs.ConfigKafka2Ds, buffer *BoundedBuffer, stats *Stats) (*KafkaConsumer, error)

// Start 启动消费者（多协程并发消费多个分区）
func (kc *KafkaConsumer) Start() error

// Stop 停止消费者
func (kc *KafkaConsumer) Stop()

// consumePartition 单个分区的消费协程
func (kc *KafkaConsumer) consumePartition(partition int32) {
    defer kc.wg.Done()
    
    for {
        select {
        case <-kc.ctx.Done():
            return
        default:
            ev := kc.consumer.Poll(100)
            if ev == nil {
                continue
            }
            
            switch e := ev.(type) {
            case *kafka.Message:
                // 1. 解析 Protobuf 消息
                msg := &model.RealMqttPrder01{}
                if err := proto.Unmarshal(e.Value, msg); err != nil {
                    kc.stats.RecordError(err)
                    continue
                }
                
                // 2. 推送到缓冲区（满时自动丢弃最旧）
                kc.buffer.Push(msg)
                kc.stats.RecordProduced()
                
                // 3. 手动提交 offset（可选，根据配置）
                if !kc.config.KafkaConfigConsumer["enable.auto.commit"].(bool) {
                    kc.consumer.CommitMessage(e)
                }
                
            case kafka.Error:
                kc.stats.RecordError(e)
                log.Printf("Kafka error: %v", e)
            }
        }
    }
}
```

#### 2.1.3 并发模型

```
┌─────────────────────────────────────────────┐
│          KafkaConsumer (协调器)              │
│  ┌─────────────┐  ┌─────────────┐          │
│  │ Goroutine 1 │  │ Goroutine 2 │  ...     │
│  │ Partition 0 │  │ Partition 1 │          │
│  └──────┬──────┘  └──────┬──────┘          │
│         │                │                  │
│         └────────┬───────┘                  │
│                  ▼                          │
│         ┌────────────────┐                  │
│         │ Bounded Buffer │                  │
│         └────────────────┘                  │
└─────────────────────────────────────────────┘
```

**设计要点**:
- 每个 Kafka partition 启动一个独立协程消费
- **分区数量**：从配置 `kafka_consumer.partition_num` 读取（当前为 10）
- 使用 `confluent-kafka-go` 的 C 库实现，性能优异
- 支持手动/自动 offset 提交（由配置决定）
- 错误处理和统计上报

#### 2.1.4 分区分配策略

```go
// 启动时根据 kafka_consumer.partition_num 创建对应数量的协程
partitionNum := cfg.KafkaPartitionNum_Consumer  // 从配置读取，例如 10
for partition := 0; partition < partitionNum; partition++ {
    go kc.consumePartition(int32(partition))
}
```

**注意**：
- ⚠️ **不要**使用 `kafka_producer.partition_num`，那是备用生产者的配置
- ✅ **正确使用** `kafka_consumer.partition_num` 作为消费者分区数

---

### 2.2 HTTP Producer 模块（消费者）

**职责**: 从缓冲区获取数据，通过 HTTP POST 发送到目标服务器

**包路径**: `internal/producer/http_producer.go`

#### 2.2.1 核心结构

```go
// HTTPProducer HTTP 生产者
type HTTPProducer struct {
    config     *configs.ConfigKafka2Ds
    buffer     *BoundedBuffer
    stats      *Stats
    httpClient *http.Client
    targetURL  string
    workerNum  int
    ctx        context.Context
    cancel     context.CancelFunc
    wg         sync.WaitGroup
}

// HTTPConfig HTTP 配置
type HTTPConfig struct {
    URL         string        `json:"url"`
    Timeout     time.Duration `json:"timeout"`
    MaxRetries  int           `json:"max_retries"`
    RetryDelay  time.Duration `json:"retry_delay"`
}
```

#### 2.2.2 核心方法

```go
// NewHTTPProducer 创建 HTTP 生产者
func NewHTTPProducer(cfg *configs.ConfigKafka2Ds, buffer *BoundedBuffer, stats *Stats) (*HTTPProducer, error)

// Start 启动消费者协程池
func (hp *HTTPProducer) Start() error

// Stop 停止消费者
func (hp *HTTPProducer) Stop()

// worker 单个工作协程
func (hp *HTTPProducer) worker(id int) {
    defer hp.wg.Done()
    
    for {
        select {
        case <-hp.ctx.Done():
            return
        default:
            // 1. 从缓冲区获取数据（阻塞式）
            data, ok := hp.buffer.Pop(hp.ctx)
            if !ok {
                return // 缓冲区已关闭
            }
            
            // 2. 序列化为 JSON
            jsonData, err := json.Marshal(data)
            if err != nil {
                hp.stats.RecordError(err)
                continue
            }
            
            // 3. 发送 HTTP POST（带重试）
            success := false
            for retry := 0; retry < hp.config.MaxRetries; retry++ {
                if err := hp.sendHTTP(jsonData); err == nil {
                    success = true
                    hp.stats.RecordConsumed()
                    break
                }
                
                // 重试前等待
                if retry < hp.config.MaxRetries-1 {
                    time.Sleep(hp.config.RetryDelay)
                }
            }
            
            if !success {
                hp.stats.RecordFailed()
                // 数据已丢弃（符合设计：允许丢失）
            }
        }
    }
}

// sendHTTP 发送单个 HTTP 请求
func (hp *HTTPProducer) sendHTTP(data []byte) error {
    ctx, cancel := context.WithTimeout(hp.ctx, hp.config.Timeout)
    defer cancel()
    
    req, err := http.NewRequestWithContext(ctx, "POST", hp.targetURL, bytes.NewReader(data))
    if err != nil {
        return err
    }
    
    req.Header.Set("Content-Type", "application/json")
    
    resp, err := hp.httpClient.Do(req)
    if err != nil {
        return err
    }
    defer resp.Body.Close()
    
    if resp.StatusCode < 200 || resp.StatusCode >= 300 {
        return fmt.Errorf("HTTP status: %d", resp.StatusCode)
    }
    
    return nil
}
```

#### 2.2.3 并发模型

```
┌─────────────────────────────────────────────┐
│         HTTPProducer (协调器)                │
│  ┌─────────────┐  ┌─────────────┐          │
│  │ Goroutine 1 │  │ Goroutine 2 │  ...     │
│  │  Worker 1   │  │  Worker 2   │          │
│  └──────┬──────┘  └──────┬──────┘          │
│         │                │                  │
│         └────────┬───────┘                  │
│                  ▼                          │
│         ┌────────────────┐                  │
│         │ Bounded Buffer │                  │
│         └────────────────┘                  │
└─────────────────────────────────────────────┘
```

**设计要点**:
- Worker Pool 模式，协程数由 `worker.num` 配置
- 支持重试机制，避免临时网络故障导致数据丢失
- 超时控制，防止单个请求阻塞过久
- 失败时直接丢弃（符合"允许丢弃未处理数据"的要求）

---

### 2.3 Bounded Buffer 模块（核心）

**职责**: 连接生产者和消费者的有界缓冲区，实现背压处理

**包路径**: `internal/buffer/bounded_buffer.go`

#### 2.3.1 核心结构

```go
// BoundedBuffer 有界缓冲区（环形队列实现）
type BoundedBuffer struct {
    data     []*model.RealMqttPrder01
    head     int           // 队首索引（出队位置）
    tail     int           // 队尾索引（入队位置）
    size     int           // 当前元素数量
    capacity int           // 缓冲区容量
    mu       sync.RWMutex
    cond     *sync.Cond    // 条件变量（消费者等待）
    closed   bool
}
```

#### 2.3.2 核心方法

```go
// NewBoundedBuffer 创建有界缓冲区
func NewBoundedBuffer(capacity int) *BoundedBuffer {
    b := &BoundedBuffer{
        data:     make([]*model.RealMqttPrder01, capacity),
        capacity: capacity,
        head:     0,
        tail:     0,
        size:     0,
        closed:   false,
    }
    b.cond = sync.NewCond(&b.mu)
    return b
}

// Push 入队操作（核心：满时丢弃最旧数据）
func (b *BoundedBuffer) Push(data *model.RealMqttPrder01) bool {
    b.mu.Lock()
    defer b.mu.Unlock()
    
    if b.closed {
        return false
    }
    
    // 缓冲区满时，丢弃最旧数据（队首）
    if b.size == b.capacity {
        // 移动队首指针，相当于丢弃
        b.head = (b.head + 1) % b.capacity
        b.size--
        // 统计丢弃数（由调用方记录）
    }
    
    // 新数据入队
    b.data[b.tail] = data
    b.tail = (b.tail + 1) % b.capacity
    b.size++
    
    // 通知等待的消费者
    b.cond.Signal()
    
    return true
}

// Pop 出队操作（阻塞式）
func (b *BoundedBuffer) Pop(ctx context.Context) (*model.RealMqttPrder01, bool) {
    b.mu.Lock()
    defer b.mu.Unlock()
    
    // 等待数据或关闭信号
    for b.size == 0 && !b.closed {
        // 使用 goroutine 处理 context 取消
        done := make(chan struct{})
        go func() {
            select {
            case <-ctx.Done():
                b.mu.Lock()
                b.cond.Broadcast() // 唤醒所有等待者
                b.mu.Unlock()
            case <-done:
            }
        }()
        
        b.cond.Wait()
        close(done)
        
        if ctx.Err() != nil {
            return nil, false
        }
    }
    
    if b.size == 0 {
        return nil, false // 缓冲区已关闭且无数据
    }
    
    // 出队
    data := b.data[b.head]
    b.data[b.head] = nil // 帮助 GC
    b.head = (b.head + 1) % b.capacity
    b.size--
    
    return data, true
}

// TryPop 非阻塞出队
func (b *BoundedBuffer) TryPop() (*model.RealMqttPrder01, bool) {
    b.mu.Lock()
    defer b.mu.Unlock()
    
    if b.size == 0 {
        return nil, false
    }
    
    data := b.data[b.head]
    b.data[b.head] = nil
    b.head = (b.head + 1) % b.capacity
    b.size--
    
    return data, true
}

// Len 当前元素数量
func (b *BoundedBuffer) Len() int {
    b.mu.RLock()
    defer b.mu.RUnlock()
    return b.size
}

// Close 关闭缓冲区
func (b *BoundedBuffer) Close() {
    b.mu.Lock()
    defer b.mu.Unlock()
    
    b.closed = true
    b.cond.Broadcast() // 唤醒所有等待的消费者
}

// IsClosed 是否已关闭
func (b *BoundedBuffer) IsClosed() bool {
    b.mu.RLock()
    defer b.mu.RUnlock()
    return b.closed
}
```

**设计要点**:
- 环形队列实现，O(1) 入队/出队
- 满时自动丢弃最旧数据（FIFO 策略）
- 条件变量实现高效的等待/通知机制
- 支持 context 取消，优雅退出
- 线程安全，支持多生产者多消费者

---

### 2.4 Stats Monitor 模块

**职责**: 收集和上报运行时统计信息

**包路径**: `internal/stats/monitor.go`

#### 2.4.1 核心结构

```go
// Stats 运行时统计
type Stats struct {
    mu sync.RWMutex
    
    // 生产者统计
    ProducedCount int64     `json:"produced_count"`
    DroppedCount  int64     `json:"dropped_count"`
    produceTimes  []time.Time // 用于计算速率（滑动窗口）
    
    // 消费者统计
    ConsumedCount int64     `json:"consumed_count"`
    FailedCount   int64     `json:"failed_count"`
    consumeTimes  []time.Time
    
    // 延迟统计
    latencies     []float64 // 滑动窗口
    
    // 错误统计
    Errors        []error   `json:"errors,omitempty"`
    
    // 缓冲区状态
    BufferSize    int       `json:"buffer_size"`
    
    LastUpdate    time.Time `json:"last_update"`
}
```

#### 2.4.2 核心方法

```go
// NewStats 创建统计对象
func NewStats() *Stats

// RecordProduced 记录生产一条消息
func (s *Stats) RecordProduced()

// RecordDropped 记录丢弃一条消息
func (s *Stats) RecordDropped()

// RecordConsumed 记录消费一条消息（带延迟计算）
func (s *Stats) RecordConsumed(timestamp int64)

// RecordFailed 记录消费失败
func (s *Stats) RecordFailed()

// RecordError 记录错误
func (s *Stats) RecordError(err error)

// GetSnapshot 获取统计快照
func (s *Stats) GetSnapshot(bufferSize int) StatsSnapshot

// Report 定期上报统计（goroutine）
func (s *Stats) Report(ctx context.Context, interval time.Duration)
```

**设计要点**:
- 使用滑动窗口计算实时速率
- 支持延迟统计（消息从生产到消费的时间）
- 定期日志上报，便于监控
- 线程安全

---

### 2.5 Resource Manager 模块

**职责**: 统一管理所有外部资源客户端的生命周期

**包路径**: `internal/resource/manager.go`

#### 2.5.1 核心结构

```go
// ResourceManager 资源管理器（单例）
type ResourceManager struct {
    mu               sync.RWMutex
    kafkaConsumer    *kafka.Consumer
    kafkaProducer    *kafka.Producer
    mysqlClient      *sqlx.DB
    clickhouseClient *sql.DB
    redisClient      *redis.Client
    config           *configs.ConfigKafka2Ds
    initialized      bool
}
```

#### 2.5.2 核心方法

```go
// GetResourceManager 获取全局资源管理器实例
func GetResourceManager() *ResourceManager

// Initialize 初始化所有资源
func (rm *ResourceManager) Initialize(cfg *configs.ConfigKafka2Ds) error

// GetKafkaConsumer 获取 Kafka 消费者
func (rm *ResourceManager) GetKafkaConsumer() (*kafka.Consumer, error)

// GetKafkaProducer 获取 Kafka 生产者
func (rm *ResourceManager) GetKafkaProducer() (*kafka.Producer, error)

// GetMySQLClient 获取 MySQL 客户端（预留）
func (rm *ResourceManager) GetMySQLClient() (*sqlx.DB, error)

// GetClickHouseClient 获取 ClickHouse 客户端（预留）
func (rm *ResourceManager) GetClickHouseClient() (*sql.DB, error)

// GetRedisClient 获取 Redis 客户端（预留）
func (rm *ResourceManager) GetRedisClient() (*redis.Client, error)

// Close 关闭所有资源
func (rm *ResourceManager) Close() error
```

**设计要点**:
- 单例模式，全局唯一
- 统一生命周期管理
- 懒加载（按需初始化）
- 预留 MySQL/ClickHouse/Redis 接口

---

### 2.6 Log Manager 模块

**职责**: 统一的日志管理

**包路径**: `internal/log/logger.go`

```go
// 使用标准库 log 或第三方库（如 zap/logrus）
// 根据配置动态调整日志级别

func InitLogger(level string)
func Debug(format string, v ...interface{})
func Info(format string, v ...interface{})
func Warn(format string, v ...interface{})
func Error(format string, v ...interface{})
```

---

## 3. 模块依赖关系

```
┌────────────────────────────────────────────────────┐
│                    main.go                         │
│                      │                             │
│                      ▼                             │
│  ┌───────────────────────────────────────────┐    │
│  │           Resource Manager                 │    │
│  └───────────────────────────────────────────┘    │
│                      │                             │
│         ┌────────────┴────────────┐               │
│         ▼                         ▼               │
│  ┌─────────────┐           ┌─────────────┐       │
│  │   Kafka     │           │    HTTP     │       │
│  │  Consumer   │           │  Producer   │       │
│  │  (生产者)    │           │  (消费者)    │       │
│  └──────┬──────┘           └──────┬──────┘       │
│         │                         │               │
│         │    ┌───────────────┐    │               │
│         └───▶│   Bounded     │◀───┘               │
│              │   Buffer      │                    │
│              └───────────────┘                    │
│                      │                             │
│                      ▼                             │
│  ┌───────────────────────────────────────────┐    │
│  │            Stats Monitor                  │    │
│  └───────────────────────────────────────────┘    │
└────────────────────────────────────────────────────┘
```

---

## 4. 启动流程

```go
func main() {
    // 1. 加载配置
    cfg := configs.GetInstance_Kafka2Ds("./configs/config_kafka2ds.json")
    
    // 2. 初始化日志
    log.InitLogger(cfg.Log.Level)
    
    // 3. 初始化资源管理器
    rm := resource.GetResourceManager()
    if err := rm.Initialize(cfg); err != nil {
        log.Fatal("初始化资源管理器失败：%v", err)
    }
    
    // 4. 创建有界缓冲区
    buffer := buffer.NewBoundedBuffer(DefaultBufferCapacity)
    
    // 5. 创建统计监控
    stats := stats.NewStats()
    
    // 6. 创建并启动 Kafka Consumer
    kafkaConsumer, err := consumer.NewKafkaConsumer(cfg, buffer, stats)
    if err != nil {
        log.Fatal("创建 Kafka Consumer 失败：%v", err)
    }
    kafkaConsumer.Start()
    
    // 7. 创建并启动 HTTP Producer
    httpProducer, err := producer.NewHTTPProducer(cfg, buffer, stats)
    if err != nil {
        log.Fatal("创建 HTTP Producer 失败：%v", err)
    }
    httpProducer.Start()
    
    // 8. 启动统计上报
    go stats.Report(context.Background(), StatsReportInterval)
    
    // 9. 等待退出信号
    waitForSignal()
    
    // 10. 优雅关闭
    httpProducer.Stop()
    kafkaConsumer.Stop()
    buffer.Close()
    rm.Close()
}
```

---

## 5. 错误处理策略

| 错误类型 | 处理策略 |
|----------|----------|
| Kafka 连接失败 | 重试 3 次，失败后退出 |
| Kafka 消息解析失败 | 记录错误，跳过该消息 |
| HTTP 发送失败 | 重试 3 次，仍失败则丢弃 |
| HTTP 超时 | 重试 2 次，仍超时则丢弃 |
| 缓冲区操作失败 | 记录错误，继续处理 |
| 配置加载失败 | 直接退出 |

---

## 6. 性能优化点

1. **多分区并发消费**: 每个 Kafka partition 独立协程
2. **Worker Pool**: HTTP Producer 使用协程池，避免并发过高
3. **环形队列**: O(1) 入队/出队，无内存分配
4. **零拷贝**: 尽可能复用缓冲区，减少 GC 压力
5. **批量发送**: 未来可扩展支持批量 HTTP 发送

---

## 7. 扩展性设计

- **MySQL/ClickHouse/Redis**: 已预留接口，需要时启用
- **Kafka Producer**: 预留，可用于数据备份或转发
- **批量处理**: HTTP Producer 支持扩展批量发送
- **监控集成**: Stats 模块可对接 Prometheus 等监控系统
