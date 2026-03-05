# 测试模块设计文档 (test.md)

## 1. 测试策略总览

采用**分层测试**策略，覆盖单元测试、集成测试、压力测试：

```
┌─────────────────────────────────────────────────────┐
│                  测试金字塔                         │
│                                                     │
│              ╱¯¯¯¯¯¯¯¯¯¯¯╲                         │
│             ╱  E2E 测试    ╲                        │
│            ╱   (手动/自动)  ╲                       │
│           ╱─────────────────╲                       │
│          ╱   集成测试        ╲                      │
│         ╱  (模块间交互)      ╲                     │
│        ╱─────────────────────╲                     │
│       ╱      单元测试          ╲                    │
│      ╱    (核心逻辑覆盖)        ╲                   │
│     ╱──────────────────────────╲                    │
│    ╱                            ╲                   │
│   ╱══════════════════════════════╲                  │
│          测试数量 vs 测试成本                        │
└─────────────────────────────────────────────────────┘
```

**测试覆盖率目标**:
- 核心模块（BoundedBuffer）：≥ 90%
- 业务模块（Consumer/Producer）：≥ 70%
- 配置/工具模块：≥ 50%

---

## 2. 单元测试

### 2.1 Bounded Buffer 测试

**文件**: `internal/buffer/bounded_buffer_test.go`

```go
package buffer

import (
    "context"
    "sync"
    "testing"
    "time"
    
    "cegustock.com/msgfwdsvr/internal/model"
    "github.com/stretchr/testify/assert"
)

// TestBoundedBuffer_Basic 基础功能测试
func TestBoundedBuffer_Basic(t *testing.T) {
    buf := NewBoundedBuffer(10)
    
    // 测试 Push
    msg := &model.RealMqttPrder01{Name: "test"}
    assert.True(t, buf.Push(msg))
    assert.Equal(t, 1, buf.Len())
    
    // 测试 Pop
    ctx := context.Background()
    popped, ok := buf.Pop(ctx)
    assert.True(t, ok)
    assert.Equal(t, "test", popped.Name)
    assert.Equal(t, 0, buf.Len())
}

// TestBoundedBuffer_DropPolicy 丢弃策略测试（核心）
func TestBoundedBuffer_DropPolicy(t *testing.T) {
    capacity := 5
    buf := NewBoundedBuffer(capacity)
    
    // 填满缓冲区
    for i := 0; i < capacity; i++ {
        buf.Push(&model.RealMqttPrder01{Name: string(rune('A' + i))})
    }
    assert.Equal(t, capacity, buf.Len())
    
    // 再 Push 一个，应该触发丢弃（最旧的 A 被丢弃）
    buf.Push(&model.RealMqttPrder01{Name: "F"})
    assert.Equal(t, capacity, buf.Len())
    
    // 依次弹出，应该是 B, C, D, E, F
    expected := []string{"B", "C", "D", "E", "F"}
    for _, exp := range expected {
        msg, ok := buf.TryPop()
        assert.True(t, ok)
        assert.Equal(t, exp, msg.Name)
    }
}

// TestBoundedBuffer_Concurrent 并发测试
func TestBoundedBuffer_Concurrent(t *testing.T) {
    buf := NewBoundedBuffer(100)
    ctx := context.Background()
    
    var wg sync.WaitGroup
    
    // 启动 10 个生产者
    wg.Add(10)
    for i := 0; i < 10; i++ {
        go func(id int) {
            defer wg.Done()
            for j := 0; j < 100; j++ {
                buf.Push(&model.RealMqttPrder01{
                    Name:  string(rune('A' + id)),
                    Time:  time.Now().Unix(),
                })
            }
        }(i)
    }
    
    // 启动 10 个消费者
    wg.Add(10)
    for i := 0; i < 10; i++ {
        go func() {
            defer wg.Done()
            for j := 0; j < 100; j++ {
                buf.Pop(ctx)
            }
        }()
    }
    
    wg.Wait()
    assert.Equal(t, 0, buf.Len())
}

// TestBoundedBuffer_Close 关闭测试
func TestBoundedBuffer_Close(t *testing.T) {
    buf := NewBoundedBuffer(10)
    
    // 关闭后不能 Push
    buf.Close()
    assert.False(t, buf.Push(&model.RealMqttPrder01{}))
    assert.True(t, buf.IsClosed())
    
    // 关闭后 Pop 立即返回 false
    ctx := context.Background()
    _, ok := buf.Pop(ctx)
    assert.False(t, ok)
}

// TestBoundedBuffer_ContextCancel Context 取消测试
func TestBoundedBuffer_ContextCancel(t *testing.T) {
    buf := NewBoundedBuffer(10)
    
    ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
    defer cancel()
    
    // 空缓冲区 Pop 应该被 context 超时唤醒
    start := time.Now()
    _, ok := buf.Pop(ctx)
    assert.False(t, ok)
    assert.GreaterOrEqual(t, time.Since(start), 100*time.Millisecond)
}

// TestBoundedBuffer_TryPop 非阻塞 Pop 测试
func TestBoundedBuffer_TryPop(t *testing.T) {
    buf := NewBoundedBuffer(10)
    
    // 空缓冲区 TryPop 立即返回
    _, ok := buf.TryPop()
    assert.False(t, ok)
    
    // Push 后再 TryPop
    buf.Push(&model.RealMqttPrder01{Name: "test"})
    msg, ok := buf.TryPop()
    assert.True(t, ok)
    assert.Equal(t, "test", msg.Name)
}

// BenchmarkBoundedBuffer_PushPop 性能基准测试
func BenchmarkBoundedBuffer_PushPop(b *testing.B) {
    buf := NewBoundedBuffer(10000)
    ctx := context.Background()
    
    b.ResetTimer()
    for i := 0; i < b.N; i++ {
        buf.Push(&model.RealMqttPrder01{Time: int64(i)})
        buf.Pop(ctx)
    }
}

// BenchmarkBoundedBuffer_Concurrent 并发性能基准测试
func BenchmarkBoundedBuffer_Concurrent(b *testing.B) {
    buf := NewBoundedBuffer(10000)
    ctx := context.Background()
    
    b.ResetTimer()
    b.RunParallel(func(pb *testing.PB) {
        for pb.Next() {
            buf.Push(&model.RealMqttPrder01{Time: time.Now().UnixNano()})
            buf.Pop(ctx)
        }
    })
}
```

---

### 2.2 Kafka Consumer 测试

**文件**: `internal/consumer/kafka_consumer_test.go`

```go
package consumer

import (
    "testing"
    "time"
    
    "cegustock.com/msgfwdsvr/configs"
    "cegustock.com/msgfwdsvr/internal/buffer"
    "cegustock.com/msgfwdsvr/internal/stats"
    "github.com/stretchr/testify/assert"
)

// TestKafkaConsumer_ConfigValidation 配置校验测试
func TestKafkaConsumer_ConfigValidation(t *testing.T) {
    buf := buffer.NewBoundedBuffer(100)
    st := stats.NewStats()
    
    // 测试空配置
    cfg := &configs.ConfigKafka2Ds{}
    _, err := NewKafkaConsumer(cfg, buf, st)
    assert.Error(t, err)
    
    // 测试缺少 Topic
    cfg.KafkaConfigConsumer = map[string]interface{}{
        "bootstrap.servers": "localhost:9092",
    }
    _, err = NewKafkaConsumer(cfg, buf, st)
    assert.Error(t, err)
}

// TestKafkaConsumer_MessageParsing 消息解析测试（Mock）
func TestKafkaConsumer_MessageParsing(t *testing.T) {
    // 使用 Mock Kafka 消息
    // 实际测试需要启动 Kafka 或使用 Mock 库
    t.Skip("需要 Kafka 环境，暂时跳过")
}

// TestKafkaConsumer_Rebalance 重平衡测试
func TestKafkaConsumer_Rebalance(t *testing.T) {
    t.Skip("需要 Kafka 集群环境，暂时跳过")
}
```

---

### 2.3 HTTP Producer 测试

**文件**: `internal/producer/http_producer_test.go`

```go
package producer

import (
    "context"
    "net/http"
    "net/http/httptest"
    "sync/atomic"
    "testing"
    "time"
    
    "cegustock.com/msgfwdsvr/configs"
    "cegustock.com/msgfwdsvr/internal/buffer"
    "cegustock.com/msgfwdsvr/internal/model"
    "cegustock.com/msgfwdsvr/internal/stats"
    "github.com/stretchr/testify/assert"
)

// TestHTTPProducer_BasicSend 基础发送测试
func TestHTTPProducer_BasicSend(t *testing.T) {
    // 创建 Mock HTTP 服务器
    var received int32
    server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
        atomic.AddInt32(&received, 1)
        w.WriteHeader(http.StatusOK)
    }))
    defer server.Close()
    
    // 创建配置
    cfg := &configs.ConfigKafka2Ds{
        Http_Producer: server.URL,
        WorkerNum:     2,
    }
    
    buf := buffer.NewBoundedBuffer(100)
    st := stats.NewStats()
    
    producer, err := NewHTTPProducer(cfg, buf, st)
    assert.NoError(t, err)
    
    // 启动生产者
    assert.NoError(t, producer.Start())
    
    // 推送消息
    for i := 0; i < 10; i++ {
        buf.Push(&model.RealMqttPrder01{Name: "test"})
    }
    
    // 等待处理
    time.Sleep(500 * time.Millisecond)
    
    // 停止生产者
    producer.Stop()
    
    // 验证所有消息都被处理
    assert.Equal(t, int32(10), atomic.LoadInt32(&received))
}

// TestHTTPProducer_Retry 重试机制测试
func TestHTTPProducer_Retry(t *testing.T) {
    var attempts int32
    
    // Mock 服务器：前 2 次返回 500，第 3 次返回 200
    server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
        count := atomic.AddInt32(&attempts, 1)
        if count <= 2 {
            w.WriteHeader(http.StatusInternalServerError)
        } else {
            w.WriteHeader(http.StatusOK)
        }
    }))
    defer server.Close()
    
    cfg := &configs.ConfigKafka2Ds{
        Http_Producer: server.URL,
        WorkerNum:     1,
    }
    
    buf := buffer.NewBoundedBuffer(100)
    st := stats.NewStats()
    
    producer, err := NewHTTPProducer(cfg, buf, st)
    assert.NoError(t, err)
    producer.Start()
    defer producer.Stop()
    
    buf.Push(&model.RealMqttPrder01{Name: "test"})
    time.Sleep(500 * time.Millisecond)
    
    // 验证重试了 3 次
    assert.Equal(t, int32(3), atomic.LoadInt32(&attempts))
}

// TestHTTPProducer_Timeout 超时测试
func TestHTTPProducer_Timeout(t *testing.T) {
    // Mock 服务器：延迟 2 秒返回
    server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
        time.Sleep(2 * time.Second)
        w.WriteHeader(http.StatusOK)
    }))
    defer server.Close()
    
    cfg := &configs.ConfigKafka2Ds{
        Http_Producer: server.URL,
        WorkerNum:     1,
    }
    
    buf := buffer.NewBoundedBuffer(100)
    st := stats.NewStats()
    
    producer, err := NewHTTPProducer(cfg, buf, st)
    assert.NoError(t, err)
    producer.Start()
    defer producer.Stop()
    
    buf.Push(&model.RealMqttPrder01{Name: "test"})
    time.Sleep(500 * time.Millisecond)
    
    // 验证失败（超时）
    stats := st.GetSnapshot(buf.Len())
    assert.Greater(t, stats.FailedCount, int64(0))
}

// TestHTTPProducer_ServerError 服务器错误处理
func TestHTTPProducer_ServerError(t *testing.T) {
    // Mock 服务器：始终返回 500
    server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
        w.WriteHeader(http.StatusInternalServerError)
    }))
    defer server.Close()
    
    cfg := &configs.ConfigKafka2Ds{
        Http_Producer: server.URL,
        WorkerNum:     1,
    }
    
    buf := buffer.NewBoundedBuffer(100)
    st := stats.NewStats()
    
    producer, err := NewHTTPProducer(cfg, buf, st)
    assert.NoError(t, err)
    producer.Start()
    defer producer.Stop()
    
    buf.Push(&model.RealMqttPrder01{Name: "test"})
    time.Sleep(500 * time.Millisecond)
    
    // 验证失败（达到最大重试次数后丢弃）
    stats := st.GetSnapshot(buf.Len())
    assert.Greater(t, stats.FailedCount, int64(0))
}
```

---

### 2.4 Stats Monitor 测试

**文件**: `internal/stats/monitor_test.go`

```go
package stats

import (
    "testing"
    "time"
    
    "github.com/stretchr/testify/assert"
)

// TestStats_Basic 基础统计测试
func TestStats_Basic(t *testing.T) {
    st := NewStats()
    
    st.RecordProduced()
    st.RecordProduced()
    st.RecordProduced()
    
    snapshot := st.GetSnapshot(0)
    assert.Equal(t, int64(3), snapshot.ProducedCount)
}

// TestStats_Dropped 丢弃统计测试
func TestStats_Dropped(t *testing.T) {
    st := NewStats()
    
    st.RecordDropped()
    st.RecordDropped()
    
    snapshot := st.GetSnapshot(0)
    assert.Equal(t, int64(2), snapshot.DroppedCount)
}

// TestStats_Latency 延迟统计测试
func TestStats_Latency(t *testing.T) {
    st := NewStats()
    
    now := time.Now().UnixMilli()
    st.RecordConsumed(now - 100) // 100ms 前
    st.RecordConsumed(now - 50)  // 50ms 前
    
    snapshot := st.GetSnapshot(0)
    assert.InDelta(t, 75.0, snapshot.AvgLatency, 1.0)
}

// TestStats_Rate 速率计算测试
func TestStats_Rate(t *testing.T) {
    st := NewStats()
    
    // 模拟 10 条消息在 1 秒内
    for i := 0; i < 10; i++ {
        st.RecordProduced()
    }
    
    snapshot := st.GetSnapshot(0)
    assert.Greater(t, snapshot.ProduceRate, 0.0)
}

// TestStats_Concurrent 并发安全测试
func TestStats_Concurrent(t *testing.T) {
    st := NewStats()
    
    done := make(chan bool)
    
    // 启动 10 个协程并发记录
    for i := 0; i < 10; i++ {
        go func() {
            for j := 0; j < 100; j++ {
                st.RecordProduced()
                st.RecordConsumed(time.Now().UnixMilli())
            }
            done <- true
        }()
    }
    
    // 等待所有协程完成
    for i := 0; i < 10; i++ {
        <-done
    }
    
    snapshot := st.GetSnapshot(0)
    assert.Equal(t, int64(1000), snapshot.ProducedCount)
    assert.Equal(t, int64(1000), snapshot.ConsumedCount)
}
```

---

### 2.5 Resource Manager 测试

**文件**: `internal/resource/manager_test.go`

```go
package resource

import (
    "testing"
    
    "cegustock.com/msgfwdsvr/configs"
    "github.com/stretchr/testify/assert"
)

// TestResourceManager_Singleton 单例测试
func TestResourceManager_Singleton(t *testing.T) {
    rm1 := GetResourceManager()
    rm2 := GetResourceManager()
    
    assert.Same(t, rm1, rm2)
}

// TestResourceManager_Initialize 初始化测试
func TestResourceManager_Initialize(t *testing.T) {
    rm := GetResourceManager()
    
    // 测试空配置
    cfg := &configs.ConfigKafka2Ds{}
    err := rm.Initialize(cfg)
    assert.Error(t, err)
    
    // 测试有效配置（需要真实环境）
    t.Skip("需要真实 Kafka/MySQL 环境")
}

// TestResourceManager_Close 关闭测试
func TestResourceManager_Close(t *testing.T) {
    rm := GetResourceManager()
    
    // 未初始化时关闭应该成功
    err := rm.Close()
    assert.NoError(t, err)
}
```

---

## 3. 集成测试

### 3.1 Kafka → Buffer → HTTP 全链路测试

**文件**: `tests/integration/e2e_test.go`

```go
package integration

import (
    "context"
    "net/http"
    "net/http/httptest"
    "sync/atomic"
    "testing"
    "time"
    
    "cegustock.com/msgfwdsvr/configs"
    "cegustock.com/msgfwdsvr/internal/buffer"
    "cegustock.com/msgfwdsvr/internal/consumer"
    "cegustock.com/msgfwdsvr/internal/model"
    "cegustock.com/msgfwdsvr/internal/producer"
    "cegustock.com/msgfwdsvr/internal/stats"
    "github.com/stretchr/testify/assert"
)

// TestE2E_BasicFlow 全链路基础测试
func TestE2E_BasicFlow(t *testing.T) {
    t.Skip("需要 Kafka 环境")
    
    // 1. 创建 Mock HTTP 服务器
    var received int32
    server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
        atomic.AddInt32(&received, 1)
    }))
    defer server.Close()
    
    // 2. 加载配置
    cfg := loadTestConfig(server.URL)
    
    // 3. 创建组件
    buf := buffer.NewBoundedBuffer(1000)
    st := stats.NewStats()
    
    kafkaCons, _ := consumer.NewKafkaConsumer(cfg, buf, st)
    httpProd, _ := producer.NewHTTPProducer(cfg, buf, st)
    
    // 4. 启动
    kafkaCons.Start()
    httpProd.Start()
    
    // 5. 等待消息处理
    time.Sleep(5 * time.Second)
    
    // 6. 停止
    httpProd.Stop()
    kafkaCons.Stop()
    
    // 7. 验证
    assert.Greater(t, atomic.LoadInt32(&received), int64(0))
}

func loadTestConfig(httpURL string) *configs.ConfigKafka2Ds {
    return &configs.ConfigKafka2Ds{
        KafkaTopic_Consumer:        "quote.v2",
        KafkaPartitionNum_Consumer: 10,
        Http_Producer:              httpURL,
        WorkerNum:                  4,
    }
}
```

---

### 3.2 背压测试

**文件**: `tests/integration/backpressure_test.go`

```go
package integration

import (
    "context"
    "sync"
    "testing"
    "time"
    
    "cegustock.com/msgfwdsvr/internal/buffer"
    "cegustock.com/msgfwdsvr/internal/model"
    "github.com/stretchr/testify/assert"
)

// TestBackpressure_DropPolicy 背压丢弃策略测试
func TestBackpressure_DropPolicy(t *testing.T) {
    buf := buffer.NewBoundedBuffer(100)
    ctx := context.Background()
    
    var produced, dropped, consumed int64
    
    // 快速生产者
    go func() {
        for i := 0; i < 10000; i++ {
            success := buf.Push(&model.RealMqttPrder01{
                Time: time.Now().UnixNano(),
            })
            if success {
                produced++
            }
            // 不等待，快速生产
        }
    }()
    
    // 慢速消费者
    go func() {
        for {
            msg, ok := buf.Pop(ctx)
            if !ok {
                return
            }
            consumed++
            // 模拟慢速处理
            time.Sleep(1 * time.Millisecond)
        }
    }()
    
    // 等待生产完成
    time.Sleep(2 * time.Second)
    
    // 验证：有数据被丢弃
    t.Logf("Produced: %d, Consumed: %d, Buffer: %d", produced, consumed, buf.Len())
    assert.Greater(t, produced, consumed) // 生产 > 消费
}

// TestBackpressure_HighLoad 高负载测试
func TestBackpressure_HighLoad(t *testing.T) {
    buf := buffer.NewBoundedBuffer(1000)
    ctx := context.Background()
    
    var wg sync.WaitGroup
    
    // 10 个生产者
    for i := 0; i < 10; i++ {
        wg.Add(1)
        go func(id int) {
            defer wg.Done()
            for j := 0; j < 10000; j++ {
                buf.Push(&model.RealMqttPrder01{
                    Time: time.Now().UnixNano(),
                })
            }
        }(i)
    }
    
    // 5 个消费者
    for i := 0; i < 5; i++ {
        wg.Add(1)
        go func() {
            defer wg.Done()
            for j := 0; j < 20000; j++ {
                buf.Pop(ctx)
            }
        }()
    }
    
    wg.Wait()
    t.Logf("Final buffer size: %d", buf.Len())
}
```

---

## 4. 压力测试

### 4.1 缓冲区压力测试

**文件**: `tests/stress/buffer_stress_test.go`

```go
package stress

import (
    "context"
    "testing"
    "time"
    
    "cegustock.com/msgfwdsvr/internal/buffer"
    "cegustock.com/msgfwdsvr/internal/model"
)

// BenchmarkBuffer_Throughput 吞吐量基准测试
func BenchmarkBuffer_Throughput(b *testing.B) {
    buf := buffer.NewBoundedBuffer(10000)
    ctx := context.Background()
    
    b.ResetTimer()
    for i := 0; i < b.N; i++ {
        buf.Push(&model.RealMqttPrder01{Time: int64(i)})
        buf.Pop(ctx)
    }
}

// BenchmarkBuffer_Latency 延迟基准测试
func BenchmarkBuffer_Latency(b *testing.B) {
    buf := buffer.NewBoundedBuffer(10000)
    ctx := context.Background()
    
    b.ResetTimer()
    for i := 0; i < b.N; i++ {
        start := time.Now()
        buf.Push(&model.RealMqttPrder01{Time: int64(i)})
        buf.Pop(ctx)
        b.ReportMetric(float64(time.Since(start).Nanoseconds()), "ns/op")
    }
}
```

### 4.2 端到端压力测试

**文件**: `tests/stress/e2e_stress_test.go`

```go
package stress

import (
    "testing"
    "time"
    
    "cegustock.com/msgfwdsvr/internal/buffer"
    "cegustock.com/msgfwdsvr/internal/model"
)

// TestStress_SustainedLoad 持续负载测试
func TestStress_SustainedLoad(t *testing.T) {
    buf := buffer.NewBoundedBuffer(10000)
    ctx := context.Background()
    
    done := make(chan bool)
    
    // 生产者：10000 条/秒
    go func() {
        ticker := time.NewTicker(100 * time.Microsecond)
        defer ticker.Stop()
        
        count := 0
        for range ticker.C {
            if count >= 100000 {
                break
            }
            buf.Push(&model.RealMqttPrder01{
                Time: time.Now().UnixNano(),
            })
            count++
        }
        done <- true
    }()
    
    // 消费者：5000 条/秒（慢于生产者）
    go func() {
        ticker := time.NewTicker(200 * time.Microsecond)
        defer ticker.Stop()
        
        count := 0
        for range ticker.C {
            if count >= 50000 {
                break
            }
            buf.Pop(ctx)
            count++
        }
        done <- true
    }()
    
    // 等待完成
    <-done
    <-done
    
    t.Logf("Final buffer size: %d", buf.Len())
    t.Logf("Buffer capacity: %d", buf.Capacity())
}
```

---

## 5. Mock 工具

### 5.1 Kafka Mock

**文件**: `tests/mock/kafka_mock.go`

```go
package mock

import (
    "github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

// MockKafkaMessage 创建 Mock Kafka 消息
func MockKafkaMessage(key, value []byte, partition int32, offset int64) *kafka.Message {
    return &kafka.Message{
        TopicPartition: kafka.TopicPartition{
            Topic:     &[]string{"quote.v2"}[0],
            Partition: partition,
            Offset:    kafka.Offset(offset),
        },
        Value: value,
        Key:   key,
    }
}
```

### 5.2 HTTP Mock Server

**文件**: `tests/mock/http_mock.go`

```go
package mock

import (
    "net/http"
    "net/http/httptest"
)

// MockHTTPServer 创建 Mock HTTP 服务器
func MockHTTPServer(statusCode int, handler func(*http.Request)) *httptest.Server {
    return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
        if handler != nil {
            handler(r)
        }
        w.WriteHeader(statusCode)
    }))
}

// MockHTTPServerWithDelay 创建带延迟的 Mock HTTP 服务器
func MockHTTPServerWithDelay(statusCode int, delay time.Duration) *httptest.Server {
    return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
        time.Sleep(delay)
        w.WriteHeader(statusCode)
    }))
}
```

---

## 6. 测试覆盖率报告

生成覆盖率报告：

```bash
# 运行所有测试并生成覆盖率
go test -v -coverprofile=coverage.out ./...

# 生成 HTML 报告
go tool cover -html=coverage.out -o coverage.html

# 查看覆盖率概览
go tool cover -func=coverage.out
```

**覆盖率目标**:

| 模块 | 目标覆盖率 | 命令 |
|------|-----------|------|
| `internal/buffer` | ≥ 90% | `go test -cover ./internal/buffer/...` |
| `internal/consumer` | ≥ 70% | `go test -cover ./internal/consumer/...` |
| `internal/producer` | ≥ 70% | `go test -cover ./internal/producer/...` |
| `internal/stats` | ≥ 80% | `go test -cover ./internal/stats/...` |
| `internal/resource` | ≥ 50% | `go test -cover ./internal/resource/...` |

---

## 7. CI/CD 集成

### 7.1 GitHub Actions 示例

**文件**: `.github/workflows/test.yml`

```yaml
name: Tests

on: [push, pull_request]

jobs:
  test:
    runs-on: ubuntu-latest
    
    services:
      kafka:
        image: confluentinc/cp-kafka:latest
        ports:
          - 9092:9092
        env:
          KAFKA_BROKER_ID: 1
          KAFKA_ZOOKEEPER_CONNECT: localhost:2181
    
    steps:
      - uses: actions/checkout@v3
      
      - name: Set up Go
        uses: actions/setup-go@v3
        with:
          go-version: 1.21
      
      - name: Install dependencies
        run: go mod download
      
      - name: Run tests
        run: go test -v -coverprofile=coverage.out ./...
      
      - name: Upload coverage
        uses: codecov/codecov-action@v3
        with:
          file: ./coverage.out
```

---

## 8. 测试检查清单

### 8.1 单元测试检查项

- [ ] BoundedBuffer 基础功能（Push/Pop）
- [ ] BoundedBuffer 丢弃策略（FIFO）
- [ ] BoundedBuffer 并发安全
- [ ] BoundedBuffer 关闭逻辑
- [ ] BoundedBuffer Context 取消
- [ ] HTTP Producer 重试机制
- [ ] HTTP Producer 超时处理
- [ ] HTTP Producer 错误处理
- [ ] Stats 统计准确性
- [ ] Stats 并发安全

### 8.2 集成测试检查项

- [ ] Kafka → Buffer → HTTP 全链路
- [ ] 背压场景（生产 > 消费）
- [ ] 高负载场景
- [ ] 优雅关闭流程

### 8.3 压力测试检查项

- [ ] 缓冲区吞吐量
- [ ] 缓冲区延迟
- [ ] 端到端持续负载
- [ ] 内存泄漏检测

### 8.4 回归测试检查项

- [ ] 所有历史 Bug 场景
- [ ] 配置变更兼容性
- [ ] 版本升级兼容性

---

## 9. 测试数据

### 9.1 测试用 Protobuf 数据

**文件**: `tests/testdata/sample_message.pb`

生成测试数据：

```go
func CreateSampleMessage() *model.RealMqttPrder01 {
    return &model.RealMqttPrder01{
        Label:  "test",
        Name:   "浙能电力",
        Time:   time.Now().Unix(),
        Open:   5.0,
        High:   5.2,
        Low:    4.9,
        Close:  5.1,
        Volume: 10000,
        Amount: 51000,
        Pricesell: []float64{5.15, 5.16, 5.17, 5.18, 5.19},
        Volsell:   []float64{1000, 2000, 3000, 4000, 5000},
        Pricebuy:  []float64{5.14, 5.13, 5.12, 5.11, 5.10},
        Volbuy:    []float64{1000, 2000, 3000, 4000, 5000},
    }
}
```

---

## 10. 测试最佳实践

1. **测试命名**: `Test模块_功能_场景`
2. **表格驱动测试**: 多个场景用表格驱动
3. **并行测试**: 使用 `t.Parallel()` 加速
4. **Mock 外部依赖**: Kafka/HTTP 使用 Mock
5. **清理资源**: 使用 `defer` 确保资源释放
6. **断言清晰**: 使用 `testify/assert` 提高可读性
7. **基准测试**: 核心性能指标用 Benchmark
8. **覆盖率要求**: 核心模块 ≥ 90%
