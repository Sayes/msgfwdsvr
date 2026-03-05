package buffer

import (
	"context"
	"errors"
	"sync"
	"time"

	"cegustock.com/msgfwdsvr/internal/model"
)

// 错误定义
var (
	ErrBufferClosed = errors.New("bounded buffer is closed")
)

// IBoundedBuffer 缓冲区接口
type IBoundedBuffer interface {
	Push(data *model.RealMqttPrder01) bool
	Pop(ctx context.Context) (*model.RealMqttPrder01, bool)
	TryPop() (*model.RealMqttPrder01, bool)
	Len() int
	Capacity() int
	Close()
	IsClosed() bool
}

// BoundedBuffer 有界缓冲区（环形队列实现）
// 当缓冲区满时，新数据入队会自动丢弃最旧的数据（FIFO 策略）
type BoundedBuffer struct {
	data     []*model.RealMqttPrder01 // 环形队列存储
	head     int                      // 队首索引（出队位置）
	tail     int                      // 队尾索引（入队位置）
	size     int                      // 当前元素数量
	capacity int                      // 缓冲区容量
	mu       sync.RWMutex             // 读写锁
	cond     *sync.Cond               // 条件变量（消费者等待）
	closed   bool                     // 关闭标志
	
	// 统计信息（用于监控）
	droppedCount int64 // 丢弃消息数
}

// NewBoundedBuffer 创建有界缓冲区
// capacity: 缓冲区容量（建议值：10000）
func NewBoundedBuffer(capacity int) *BoundedBuffer {
	if capacity <= 0 {
		capacity = 10000 // 默认容量
	}
	
	b := &BoundedBuffer{
		data:     make([]*model.RealMqttPrder01, capacity),
		capacity: capacity,
		head:     0,
		tail:     0,
		size:     0,
		closed:   false,
		droppedCount: 0,
	}
	b.cond = sync.NewCond(&b.mu)
	return b
}

// Push 入队操作
// 当缓冲区满时，自动丢弃最旧的数据（FIFO 丢弃策略）
// 返回：是否成功（false 表示缓冲区已关闭）
func (b *BoundedBuffer) Push(data *model.RealMqttPrder01) bool {
	if data == nil {
		return false
	}
	
	b.mu.Lock()
	defer b.mu.Unlock()
	
	// 检查缓冲区是否已关闭
	if b.closed {
		return false
	}
	
	// 缓冲区满时，丢弃最旧数据（队首）
	if b.size == b.capacity {
		// 移动队首指针，相当于丢弃最旧数据
		b.head = (b.head + 1) % b.capacity
		b.size--
		b.droppedCount++
	}
	
	// 新数据入队
	b.data[b.tail] = data
	b.tail = (b.tail + 1) % b.capacity
	b.size++
	
	// 通知等待的消费者（如果有）
	b.cond.Signal()
	
	return true
}

// Pop 出队操作（阻塞式）
// 如果缓冲区为空，会阻塞等待直到有数据或 context 取消
// 返回：数据，是否成功（false 表示缓冲区已关闭且无数据）
func (b *BoundedBuffer) Pop(ctx context.Context) (*model.RealMqttPrder01, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	
	// 等待数据或关闭信号
	for b.size == 0 && !b.closed {
		// 创建一个 channel 来监听 context 取消
		done := make(chan struct{})
		go func() {
			select {
			case <-ctx.Done():
				// context 取消，唤醒所有等待者
				b.mu.Lock()
				b.cond.Broadcast()
				b.mu.Unlock()
			case <-done:
			}
		}()
		
		b.cond.Wait()
		close(done)
		
		// 检查 context 是否已取消
		if ctx.Err() != nil {
			return nil, false
		}
	}
	
	// 缓冲区已关闭且无数据
	if b.size == 0 {
		return nil, false
	}
	
	// 出队
	data := b.data[b.head]
	b.data[b.head] = nil // 帮助 GC
	b.head = (b.head + 1) % b.capacity
	b.size--
	
	return data, true
}

// TryPop 非阻塞出队
// 如果缓冲区为空，立即返回 false
// 返回：数据，是否成功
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

// Capacity 缓冲区容量
func (b *BoundedBuffer) Capacity() int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.capacity
}

// Close 关闭缓冲区
// 关闭后不能再 Push 数据，Pop 会立即返回 false
func (b *BoundedBuffer) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	
	if !b.closed {
		b.closed = true
		// 唤醒所有等待的消费者
		b.cond.Broadcast()
	}
}

// IsClosed 是否已关闭
func (b *BoundedBuffer) IsClosed() bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.closed
}

// Stats 缓冲区统计信息
type BufferStats struct {
	Size         int   `json:"size"`          // 当前元素数量
	Capacity     int   `json:"capacity"`      // 缓冲区容量
	DroppedCount int64 `json:"dropped_count"` // 丢弃消息数
	UsagePercent float64 `json:"usage_percent"` // 使用率百分比
}

// GetStats 获取统计信息
func (b *BoundedBuffer) GetStats() BufferStats {
	b.mu.RLock()
	defer b.mu.RUnlock()
	
	usagePercent := 0.0
	if b.capacity > 0 {
		usagePercent = float64(b.size) / float64(b.capacity) * 100
	}
	
	return BufferStats{
		Size:         b.size,
		Capacity:     b.capacity,
		DroppedCount: b.droppedCount,
		UsagePercent: usagePercent,
	}
}

// Clear 清空缓冲区
func (b *BoundedBuffer) Clear() {
	b.mu.Lock()
	defer b.mu.Unlock()
	
	// 清空所有数据
	for i := range b.data {
		b.data[i] = nil
	}
	b.head = 0
	b.tail = 0
	b.size = 0
}

// SetCapacity 动态调整容量（可选功能）
// 注意：这个操作会影响性能，建议在低负载时使用
func (b *BoundedBuffer) SetCapacity(newCapacity int) {
	if newCapacity <= 0 || newCapacity == b.capacity {
		return
	}
	
	b.mu.Lock()
	defer b.mu.Unlock()
	
	// 创建新缓冲区
	newData := make([]*model.RealMqttPrder01, newCapacity)
	
	// 复制现有数据
	count := b.size
	for i := 0; i < count; i++ {
		idx := (b.head + i) % b.capacity
		newData[i] = b.data[idx]
	}
	
	// 替换旧缓冲区
	b.data = newData
	b.head = 0
	b.tail = count % newCapacity
	b.size = count
	b.capacity = newCapacity
}

// Peek 查看队首元素（不出队）
// 用于调试或监控
func (b *BoundedBuffer) Peek() (*model.RealMqttPrder01, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	
	if b.size == 0 {
		return nil, false
	}
	
	return b.data[b.head], true
}

// IsFull 缓冲区是否已满
func (b *BoundedBuffer) IsFull() bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.size == b.capacity
}

// IsEmpty 缓冲区是否为空
func (b *BoundedBuffer) IsEmpty() bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.size == 0
}

// GetDroppedCount 获取丢弃消息总数
func (b *BoundedBuffer) GetDroppedCount() int64 {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.droppedCount
}

// String 返回缓冲区的字符串表示（用于调试）
func (b *BoundedBuffer) String() string {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return string([]byte(
		"Buffer[size=" + string(rune('0'+b.size)) + 
		", capacity=" + string(rune('0'+b.capacity)) + 
		", dropped=" + string(rune('0'+b.droppedCount%10)) + "]"))
}

// 时间戳辅助结构
type TimestampedMessage struct {
	Message   *model.RealMqttPrder01
	Timestamp int64 // 纳秒级时间戳
}

// BoundedBufferWithTimestamp 带时间戳的缓冲区（用于延迟统计）
type BoundedBufferWithTimestamp struct {
	data     []TimestampedMessage
	head     int
	tail     int
	size     int
	capacity int
	mu       sync.RWMutex
	cond     *sync.Cond
	closed   bool
}

// NewBoundedBufferWithTimestamp 创建带时间戳的缓冲区
func NewBoundedBufferWithTimestamp(capacity int) *BoundedBufferWithTimestamp {
	if capacity <= 0 {
		capacity = 10000
	}
	
	b := &BoundedBufferWithTimestamp{
		data:     make([]TimestampedMessage, capacity),
		capacity: capacity,
		head:     0,
		tail:     0,
		size:     0,
		closed:   false,
	}
	b.cond = sync.NewCond(&b.mu)
	return b
}

// PushWithTimestamp 入队并记录时间戳
func (b *BoundedBufferWithTimestamp) PushWithTimestamp(data *model.RealMqttPrder01) bool {
	if data == nil {
		return false
	}
	
	b.mu.Lock()
	defer b.mu.Unlock()
	
	if b.closed {
		return false
	}
	
	if b.size == b.capacity {
		b.head = (b.head + 1) % b.capacity
		b.size--
	}
	
	b.data[b.tail] = TimestampedMessage{
		Message:   data,
		Timestamp: time.Now().UnixNano(),
	}
	b.tail = (b.tail + 1) % b.capacity
	b.size++
	
	b.cond.Signal()
	return true
}

// PopWithLatency 出队并计算延迟（纳秒）
func (b *BoundedBufferWithTimestamp) PopWithLatency(ctx context.Context) (*model.RealMqttPrder01, int64, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	
	for b.size == 0 && !b.closed {
		done := make(chan struct{})
		go func() {
			select {
			case <-ctx.Done():
				b.mu.Lock()
				b.cond.Broadcast()
				b.mu.Unlock()
			case <-done:
			}
		}()
		
		b.cond.Wait()
		close(done)
		
		if ctx.Err() != nil {
			return nil, 0, false
		}
	}
	
	if b.size == 0 {
		return nil, 0, false
	}
	
	item := b.data[b.head]
	b.data[b.head] = TimestampedMessage{}
	b.head = (b.head + 1) % b.capacity
	b.size--
	
	// 计算延迟（纳秒）
	latency := time.Now().UnixNano() - item.Timestamp
	
	return item.Message, latency, true
}

// Close 关闭缓冲区
func (b *BoundedBufferWithTimestamp) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	
	if !b.closed {
		b.closed = true
		b.cond.Broadcast()
	}
}
