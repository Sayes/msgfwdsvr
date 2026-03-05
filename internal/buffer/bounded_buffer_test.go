package buffer

import (
	"context"
	"sync"
	"testing"
	"time"

	"cegustock.com/msgfwdsvr/internal/model"
	"github.com/stretchr/testify/assert"
)

// 辅助函数：创建测试消息
func createTestMessage(name string, timestamp int64) *model.RealMqttPrder01 {
	return &model.RealMqttPrder01{
		Name:  name,
		Time:  timestamp,
		Close: 10.5,
	}
}

// TestBoundedBuffer_Basic 基础功能测试
func TestBoundedBuffer_Basic(t *testing.T) {
	buf := NewBoundedBuffer(10)
	assert.NotNil(t, buf)
	assert.Equal(t, 10, buf.Capacity())
	assert.Equal(t, 0, buf.Len())
	assert.False(t, buf.IsClosed())
}

// TestBoundedBuffer_PushPop Push 和 Pop 基础测试
func TestBoundedBuffer_PushPop(t *testing.T) {
	buf := NewBoundedBuffer(10)
	ctx := context.Background()
	
	// 测试 Push
	msg := createTestMessage("test1", time.Now().Unix())
	assert.True(t, buf.Push(msg))
	assert.Equal(t, 1, buf.Len())
	
	// 测试 Pop
	popped, ok := buf.Pop(ctx)
	assert.True(t, ok)
	assert.NotNil(t, popped)
	assert.Equal(t, "test1", popped.Name)
	assert.Equal(t, 0, buf.Len())
}

// TestBoundedBuffer_DropPolicy 丢弃策略测试（核心功能）
func TestBoundedBuffer_DropPolicy(t *testing.T) {
	capacity := 5
	buf := NewBoundedBuffer(capacity)
	
	// 填满缓冲区
	for i := 0; i < capacity; i++ {
		msg := createTestMessage(string(rune('A'+i)), int64(i))
		assert.True(t, buf.Push(msg))
	}
	assert.Equal(t, capacity, buf.Len())
	
	// 再 Push 一个，应该触发丢弃（最旧的 A 被丢弃）
	msgF := createTestMessage("F", 5)
	assert.True(t, buf.Push(msgF))
	assert.Equal(t, capacity, buf.Len())
	
	// 验证丢弃统计
	stats := buf.GetStats()
	assert.Equal(t, int64(1), stats.DroppedCount)
	
	// 依次弹出，应该是 B, C, D, E, F
	expected := []string{"B", "C", "D", "E", "F"}
	ctx := context.Background()
	for _, exp := range expected {
		msg, ok := buf.Pop(ctx)
		assert.True(t, ok)
		assert.Equal(t, exp, msg.Name)
	}
	
	// 缓冲区应该为空
	assert.Equal(t, 0, buf.Len())
}

// TestBoundedBuffer_MultipleDrops 多次丢弃测试
func TestBoundedBuffer_MultipleDrops(t *testing.T) {
	capacity := 3
	buf := NewBoundedBuffer(capacity)
	ctx := context.Background()
	
	// 连续 Push 10 个数据
	for i := 0; i < 10; i++ {
		msg := createTestMessage(string(rune('A'+i%26)), int64(i))
		assert.True(t, buf.Push(msg))
	}
	
	// 应该有 7 个数据被丢弃（10 - 3 = 7）
	stats := buf.GetStats()
	assert.Equal(t, int64(7), stats.DroppedCount)
	assert.Equal(t, 3, buf.Len())
	
	// 弹出所有数据，应该是最后 3 个
	expected := []string{"H", "I", "J"}
	for _, exp := range expected {
		msg, ok := buf.Pop(ctx)
		assert.True(t, ok)
		assert.Equal(t, exp, msg.Name)
	}
}

// TestBoundedBuffer_Concurrent 并发安全测试
func TestBoundedBuffer_Concurrent(t *testing.T) {
	buf := NewBoundedBuffer(100)
	ctx := context.Background()
	
	var wg sync.WaitGroup
	produced := 0
	consumed := 0
	
	// 启动 10 个生产者
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				msg := createTestMessage(string(rune('A'+id%26)), time.Now().UnixNano())
				if buf.Push(msg) {
					produced++
				}
			}
		}(i)
	}
	
	// 启动 10 个消费者
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				if msg, ok := buf.Pop(ctx); ok && msg != nil {
					consumed++
				}
			}
		}()
	}
	
	wg.Wait()
	
	// 验证最终状态
	t.Logf("Produced: %d, Consumed: %d, Buffer: %d, Dropped: %d", 
		produced, consumed, buf.Len(), buf.GetDroppedCount())
	assert.GreaterOrEqual(t, produced, 100) // 至少有部分生产成功
}

// TestBoundedBuffer_Close 关闭测试
func TestBoundedBuffer_Close(t *testing.T) {
	buf := NewBoundedBuffer(10)
	ctx := context.Background()
	
	// Push 一些数据
	buf.Push(createTestMessage("test1", 1))
	buf.Push(createTestMessage("test2", 2))
	
	// 关闭缓冲区
	buf.Close()
	assert.True(t, buf.IsClosed())
	
	// 关闭后不能 Push
	assert.False(t, buf.Push(createTestMessage("test3", 3)))
	
	// 关闭后仍能 Pop 剩余数据
	msg, ok := buf.Pop(ctx)
	assert.True(t, ok)
	assert.Equal(t, "test1", msg.Name)
	
	msg, ok = buf.Pop(ctx)
	assert.True(t, ok)
	assert.Equal(t, "test2", msg.Name)
	
	// 数据弹完后，Pop 返回 false
	_, ok = buf.Pop(ctx)
	assert.False(t, ok)
}

// TestBoundedBuffer_ContextCancel Context 取消测试
func TestBoundedBuffer_ContextCancel(t *testing.T) {
	buf := NewBoundedBuffer(10)
	
	// 创建 100ms 超时的 context
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	
	// 空缓冲区 Pop 应该被 context 超时唤醒
	start := time.Now()
	_, ok := buf.Pop(ctx)
	assert.False(t, ok)
	elapsed := time.Since(start)
	assert.GreaterOrEqual(t, elapsed, 100*time.Millisecond)
	assert.Less(t, elapsed, 150*time.Millisecond)
}

// TestBoundedBuffer_TryPop 非阻塞 Pop 测试
func TestBoundedBuffer_TryPop(t *testing.T) {
	buf := NewBoundedBuffer(10)
	
	// 空缓冲区 TryPop 立即返回
	_, ok := buf.TryPop()
	assert.False(t, ok)
	
	// Push 后再 TryPop
	msg := createTestMessage("test", 1)
	assert.True(t, buf.Push(msg))
	
	popped, ok := buf.TryPop()
	assert.True(t, ok)
	assert.NotNil(t, popped)
	assert.Equal(t, "test", popped.Name)
	
	// 再次 TryPop 应该失败
	_, ok = buf.TryPop()
	assert.False(t, ok)
}

// TestBoundedBuffer_Peek Peek 测试
func TestBoundedBuffer_Peek(t *testing.T) {
	buf := NewBoundedBuffer(10)
	
	// 空缓冲区 Peek 返回 false
	_, ok := buf.Peek()
	assert.False(t, ok)
	
	// Push 后 Peek
	msg := createTestMessage("test", 1)
	buf.Push(msg)
	
	peeked, ok := buf.Peek()
	assert.True(t, ok)
	assert.Equal(t, "test", peeked.Name)
	
	// Peek 不应该改变缓冲区大小
	assert.Equal(t, 1, buf.Len())
}

// TestBoundedBuffer_Clear Clear 测试
func TestBoundedBuffer_Clear(t *testing.T) {
	buf := NewBoundedBuffer(10)
	
	// Push 一些数据
	for i := 0; i < 5; i++ {
		buf.Push(createTestMessage(string(rune('A'+i)), int64(i)))
	}
	assert.Equal(t, 5, buf.Len())
	
	// Clear
	buf.Clear()
	assert.Equal(t, 0, buf.Len())
	assert.True(t, buf.IsEmpty())
}

// TestBoundedBuffer_IsFull IsEmpty 测试
func TestBoundedBuffer_FullEmpty(t *testing.T) {
	buf := NewBoundedBuffer(3)
	
	// 初始为空
	assert.True(t, buf.IsEmpty())
	assert.False(t, buf.IsFull())
	
	// Push 到满
	buf.Push(createTestMessage("A", 1))
	buf.Push(createTestMessage("B", 2))
	buf.Push(createTestMessage("C", 3))
	
	assert.False(t, buf.IsEmpty())
	assert.True(t, buf.IsFull())
	
	// 再 Push 一个，触发丢弃
	buf.Push(createTestMessage("D", 4))
	assert.False(t, buf.IsEmpty())
	assert.True(t, buf.IsFull()) // 仍然是满的
}

// TestBoundedBuffer_GetStats 统计信息测试
func TestBoundedBuffer_GetStats(t *testing.T) {
	buf := NewBoundedBuffer(100)
	
	// 初始统计
	stats := buf.GetStats()
	assert.Equal(t, 0, stats.Size)
	assert.Equal(t, 100, stats.Capacity)
	assert.Equal(t, int64(0), stats.DroppedCount)
	assert.Equal(t, 0.0, stats.UsagePercent)
	
	// Push 50 个数据
	for i := 0; i < 50; i++ {
		buf.Push(createTestMessage("test", int64(i)))
	}
	
	stats = buf.GetStats()
	assert.Equal(t, 50, stats.Size)
	assert.Equal(t, 50.0, stats.UsagePercent)
}

// TestBoundedBuffer_NilData 空数据测试
func TestBoundedBuffer_NilData(t *testing.T) {
	buf := NewBoundedBuffer(10)
	
	// Push nil 应该失败
	assert.False(t, buf.Push(nil))
	assert.Equal(t, 0, buf.Len())
}

// TestBoundedBufferWithTimestamp 带时间戳的缓冲区测试
func TestBoundedBufferWithTimestamp_Basic(t *testing.T) {
	buf := NewBoundedBufferWithTimestamp(10)
	assert.NotNil(t, buf)
	
	ctx := context.Background()
	msg := createTestMessage("test", 1)
	
	// Push 并记录时间戳
	assert.True(t, buf.PushWithTimestamp(msg))
	
	// Pop 并获取延迟
	popped, latency, ok := buf.PopWithLatency(ctx)
	assert.True(t, ok)
	assert.NotNil(t, popped)
	assert.Equal(t, "test", popped.Name)
	assert.Greater(t, latency, int64(0))
	assert.Less(t, latency, int64(time.Second)) // 延迟应该很小
}

// BenchmarkBoundedBuffer_PushPop 性能基准测试
func BenchmarkBoundedBuffer_PushPop(b *testing.B) {
	buf := NewBoundedBuffer(10000)
	ctx := context.Background()
	msg := createTestMessage("bench", 1)
	
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		buf.Push(msg)
		buf.Pop(ctx)
	}
}

// BenchmarkBoundedBuffer_Concurrent 并发性能基准测试
func BenchmarkBoundedBuffer_Concurrent(b *testing.B) {
	buf := NewBoundedBuffer(10000)
	ctx := context.Background()
	
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		msg := createTestMessage("bench", time.Now().UnixNano())
		for pb.Next() {
			buf.Push(msg)
			buf.Pop(ctx)
		}
	})
}

// BenchmarkBoundedBuffer_DropPolicy 丢弃策略性能测试
func BenchmarkBoundedBuffer_DropPolicy(b *testing.B) {
	buf := NewBoundedBuffer(1000) // 小缓冲区，频繁触发丢弃
	ctx := context.Background()
	
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		msg := createTestMessage("bench", int64(i))
		buf.Push(msg)
		if i%2 == 0 {
			buf.Pop(ctx)
		}
	}
}
