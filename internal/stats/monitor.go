package stats

import (
	"context"
	"log"
	"sync"
	"time"
)

// Stats 运行时统计信息
type Stats struct {
	mu sync.RWMutex
	
	// 生产者统计
	ProducedCount int64     `json:"produced_count"`
	DroppedCount  int64     `json:"dropped_count"`
	produceTimes  []time.Time // 滑动窗口，用于计算速率
	
	// 消费者统计
	ConsumedCount int64     `json:"consumed_count"`
	FailedCount   int64     `json:"failed_count"`
	consumeTimes  []time.Time
	
	// 延迟统计（毫秒）
	latencies     []float64
	
	// 错误统计
	Errors        []error   `json:"errors,omitempty"`
	maxErrors     int       // 最大错误记录数
	
	// 时间戳
	LastUpdate    time.Time `json:"last_update"`
	StartTime     time.Time `json:"start_time"`
}

// StatsSnapshot 统计快照
type StatsSnapshot struct {
	// 生产者统计
	ProducedCount int64   `json:"produced_count"`
	DroppedCount  int64   `json:"dropped_count"`
	ProduceRate   float64 `json:"produce_rate"` // 条/秒
	
	// 消费者统计
	ConsumedCount int64   `json:"consumed_count"`
	FailedCount   int64   `json:"failed_count"`
	ConsumeRate   float64 `json:"consume_rate"` // 条/秒
	AvgLatency    float64 `json:"avg_latency"`  // 毫秒
	
	// 计算值
	DropRate      float64 `json:"drop_rate"` // 丢弃率百分比
	SuccessRate   float64 `json:"success_rate"` // 成功率百分比
	
	// 时间戳
	Timestamp     time.Time `json:"timestamp"`
	Uptime        string    `json:"uptime"` // 运行时长
}

// NewStats 创建统计对象
func NewStats() *Stats {
	now := time.Now()
	return &Stats{
		produceTimes: make([]time.Time, 0, 60), // 保留 60 秒的窗口
		consumeTimes: make([]time.Time, 0, 60),
		latencies:    make([]float64, 0, 100),  // 保留 100 个延迟样本
		Errors:       make([]error, 0, 100),
		maxErrors:    100,
		StartTime:    now,
		LastUpdate:   now,
	}
}

// RecordProduced 记录生产一条消息
func (s *Stats) RecordProduced() {
	s.mu.Lock()
	defer s.mu.Unlock()
	
	s.ProducedCount++
	s.LastUpdate = time.Now()
	
	// 添加到滑动窗口
	s.produceTimes = append(s.produceTimes, s.LastUpdate)
	
	// 保留最近 60 秒的数据
	cutoff := s.LastUpdate.Add(-60 * time.Second)
	idx := 0
	for i, t := range s.produceTimes {
		if t.After(cutoff) {
			idx = i
			break
		}
	}
	if idx > 0 {
		s.produceTimes = s.produceTimes[idx:]
	}
}

// RecordDropped 记录丢弃一条消息
func (s *Stats) RecordDropped() {
	s.mu.Lock()
	defer s.mu.Unlock()
	
	s.DroppedCount++
	s.LastUpdate = time.Now()
}

// RecordConsumed 记录消费一条消息
func (s *Stats) RecordConsumed() {
	s.mu.Lock()
	defer s.mu.Unlock()
	
	s.ConsumedCount++
	s.LastUpdate = time.Now()
	
	// 添加到滑动窗口
	s.consumeTimes = append(s.consumeTimes, s.LastUpdate)
	
	// 保留最近 60 秒的数据
	cutoff := s.LastUpdate.Add(-60 * time.Second)
	idx := 0
	for i, t := range s.consumeTimes {
		if t.After(cutoff) {
			idx = i
			break
		}
	}
	if idx > 0 {
		s.consumeTimes = s.consumeTimes[idx:]
	}
}

// RecordConsumedWithLatency 记录消费一条消息（带延迟）
func (s *Stats) RecordConsumedWithLatency(latencyMs float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	
	s.ConsumedCount++
	s.LastUpdate = time.Now()
	
	// 记录延迟
	s.latencies = append(s.latencies, latencyMs)
	
	// 保留最近 100 个样本
	if len(s.latencies) > 100 {
		s.latencies = s.latencies[len(s.latencies)-100:]
	}
	
	// 添加到滑动窗口
	s.consumeTimes = append(s.consumeTimes, s.LastUpdate)
	
	// 保留最近 60 秒的数据
	cutoff := s.LastUpdate.Add(-60 * time.Second)
	idx := 0
	for i, t := range s.consumeTimes {
		if t.After(cutoff) {
			idx = i
			break
		}
	}
	if idx > 0 {
		s.consumeTimes = s.consumeTimes[idx:]
	}
}

// RecordFailed 记录消费失败
func (s *Stats) RecordFailed() {
	s.mu.Lock()
	defer s.mu.Unlock()
	
	s.FailedCount++
	s.LastUpdate = time.Now()
}

// RecordError 记录错误
func (s *Stats) RecordError(err error) {
	if err == nil {
		return
	}
	
	s.mu.Lock()
	defer s.mu.Unlock()
	
	s.Errors = append(s.Errors, err)
	
	// 限制错误记录数量
	if len(s.Errors) > s.maxErrors {
		s.Errors = s.Errors[len(s.Errors)-s.maxErrors:]
	}
}

// calculateRate 计算速率（条/秒）
func (s *Stats) calculateRate(times []time.Time) float64 {
	if len(times) < 2 {
		return 0.0
	}
	
	// 计算时间窗口
	oldest := times[0]
	newest := times[len(times)-1]
	duration := newest.Sub(oldest).Seconds()
	
	if duration <= 0 {
		return 0.0
	}
	
	// 速率 = 数量 / 时间
	return float64(len(times)) / duration
}

// GetSnapshot 获取统计快照
func (s *Stats) GetSnapshot() StatsSnapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	
	now := time.Now()
	
	// 计算速率
	produceRate := s.calculateRate(s.produceTimes)
	consumeRate := s.calculateRate(s.consumeTimes)
	
	// 计算平均延迟
	var avgLatency float64
	if len(s.latencies) > 0 {
		sum := 0.0
		for _, lat := range s.latencies {
			sum += lat
		}
		avgLatency = sum / float64(len(s.latencies))
	}
	
	// 计算丢弃率
	dropRate := 0.0
	if s.ProducedCount > 0 {
		dropRate = float64(s.DroppedCount) / float64(s.ProducedCount) * 100
	}
	
	// 计算成功率
	successRate := 0.0
	if s.ConsumedCount+s.FailedCount > 0 {
		successRate = float64(s.ConsumedCount) / float64(s.ConsumedCount+s.FailedCount) * 100
	}
	
	// 计算运行时长
	uptime := now.Sub(s.StartTime)
	
	return StatsSnapshot{
		ProducedCount: s.ProducedCount,
		DroppedCount:  s.DroppedCount,
		ProduceRate:   produceRate,
		
		ConsumedCount: s.ConsumedCount,
		FailedCount:   s.FailedCount,
		ConsumeRate:   consumeRate,
		AvgLatency:    avgLatency,
		
		DropRate:    dropRate,
		SuccessRate: successRate,
		
		Timestamp: now,
		Uptime:    uptime.String(),
	}
}

// Report 定期上报统计（goroutine）
func (s *Stats) Report(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			snapshot := s.GetSnapshot()
			log.Printf("[STATS] Produced: %d (%.2f/s), Consumed: %d (%.2f/s), Dropped: %d (%.2f%%), AvgLatency: %.2fms, SuccessRate: %.2f%%, Uptime: %s",
				snapshot.ProducedCount,
				snapshot.ProduceRate,
				snapshot.ConsumedCount,
				snapshot.ConsumeRate,
				snapshot.DroppedCount,
				snapshot.DropRate,
				snapshot.AvgLatency,
				snapshot.SuccessRate,
				snapshot.Uptime,
			)
		}
	}
}

// Reset 重置统计（用于测试）
func (s *Stats) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	
	now := time.Now()
	s.ProducedCount = 0
	s.DroppedCount = 0
	s.ConsumedCount = 0
	s.FailedCount = 0
	s.produceTimes = make([]time.Time, 0, 60)
	s.consumeTimes = make([]time.Time, 0, 60)
	s.latencies = make([]float64, 0, 100)
	s.Errors = make([]error, 0, 100)
	s.LastUpdate = now
}

// GetErrors 获取错误列表
func (s *Stats) GetErrors() []error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	
	errors := make([]error, len(s.Errors))
	copy(errors, s.Errors)
	return errors
}

// GetUptime 获取运行时长
func (s *Stats) GetUptime() time.Duration {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return time.Since(s.StartTime)
}

// GetBufferStats 获取缓冲区相关统计（需要外部传入缓冲区状态）
func (s *Stats) GetBufferStats(bufferSize, bufferCapacity int) map[string]interface{} {
	s.mu.RLock()
	defer s.mu.RUnlock()
	
	usagePercent := 0.0
	if bufferCapacity > 0 {
		usagePercent = float64(bufferSize) / float64(bufferCapacity) * 100
	}
	
	return map[string]interface{}{
		"buffer_size":      bufferSize,
		"buffer_capacity":  bufferCapacity,
		"buffer_usage":     usagePercent,
		"produced_count":   s.ProducedCount,
		"consumed_count":   s.ConsumedCount,
		"dropped_count":    s.DroppedCount,
		"drop_rate":        float64(s.DroppedCount) / float64(s.ProducedCount+1) * 100,
	}
}
