package producer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"cegustock.com/msgfwdsvr/configs"
	"cegustock.com/msgfwdsvr/internal/buffer"
	"cegustock.com/msgfwdsvr/internal/model"
	"cegustock.com/msgfwdsvr/internal/stats"
)

// 错误定义
var (
	ErrProducerNotStarted = errors.New("http producer not started")
	ErrProducerStopped    = errors.New("http producer stopped")
	ErrInvalidConfig      = errors.New("invalid configuration")
)

// HTTPProducer HTTP 生产者（消费者角色）
type HTTPProducer struct {
	config     *configs.ConfigKafka2Ds
	buffer     buffer.IBoundedBuffer
	stats      *stats.Stats
	httpClient *http.Client
	targetURL  string
	workerNum  int
	maxRetries int
	retryDelay time.Duration
	timeout    time.Duration
	
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	
	mu        sync.RWMutex
	running   bool
	startTime time.Time
	
	// 内部统计
	sentCount    int64
	failedCount  int64
	retryCount   int64
}

// HTTPProducerConfig HTTP 生产者配置
type HTTPProducerConfig struct {
	URL         string        `json:"url"`
	Timeout     time.Duration `json:"timeout"`
	MaxRetries  int           `json:"max_retries"`
	RetryDelay  time.Duration `json:"retry_delay"`
	WorkerNum   int           `json:"worker_num"`
}

// DefaultHTTPProducerConfig 默认配置
func DefaultHTTPProducerConfig() *HTTPProducerConfig {
	return &HTTPProducerConfig{
		Timeout:    5 * time.Second,
		MaxRetries: 3,
		RetryDelay: 100 * time.Millisecond,
		WorkerNum:  12,
	}
}

// NewHTTPProducer 创建 HTTP 生产者
func NewHTTPProducer(
	cfg *configs.ConfigKafka2Ds,
	buf buffer.IBoundedBuffer,
	st *stats.Stats,
) (*HTTPProducer, error) {
	if cfg == nil {
		return nil, ErrInvalidConfig
	}
	if buf == nil {
		return nil, errors.New("buffer cannot be nil")
	}
	if st == nil {
		return nil, errors.New("stats cannot be nil")
	}
	
	// 从配置读取 HTTP 目标 URL
	targetURL := cfg.Http_Producer
	if targetURL == "" {
		return nil, errors.New("http_producer URL is empty in config")
	}
	
	// 工作协程数
	workerNum := cfg.WorkerNum
	if workerNum <= 0 {
		workerNum = 12
	}
	
	// 创建 HTTP 客户端
	httpClient := &http.Client{
		Timeout: 5 * time.Second, // 默认超时
		Transport: &http.Transport{
			MaxIdleConns:        100,
			MaxIdleConnsPerHost: 10,
			IdleConnTimeout:     90 * time.Second,
		},
	}
	
	return &HTTPProducer{
		config:     cfg,
		buffer:     buf,
		stats:      st,
		httpClient: httpClient,
		targetURL:  targetURL,
		workerNum:  workerNum,
		maxRetries: 3,
		retryDelay: 100 * time.Millisecond,
		timeout:    5 * time.Second,
		running:    false,
	}, nil
}

// Start 启动 HTTP 生产者
func (hp *HTTPProducer) Start() error {
	hp.mu.Lock()
	defer hp.mu.Unlock()
	
	if hp.running {
		return errors.New("http producer already running")
	}
	
	// 创建 context
	hp.ctx, hp.cancel = context.WithCancel(context.Background())
	hp.startTime = time.Now()
	hp.running = true
	
	// 启动工作协程池
	for i := 0; i < hp.workerNum; i++ {
		hp.wg.Add(1)
		go hp.worker(i)
	}
	
	return nil
}

// Stop 停止 HTTP 生产者
func (hp *HTTPProducer) Stop() {
	hp.mu.Lock()
	if !hp.running {
		hp.mu.Unlock()
		return
	}
	hp.running = false
	hp.mu.Unlock()
	
	// 取消 context
	if hp.cancel != nil {
		hp.cancel()
	}
	
	// 等待所有协程结束
	hp.wg.Wait()
}

// worker 单个工作协程
func (hp *HTTPProducer) worker(id int) {
	defer hp.wg.Done()
	
	for {
		select {
		case <-hp.ctx.Done():
			return
		default:
			// 从缓冲区获取数据（阻塞式）
			data, ok := hp.buffer.Pop(hp.ctx)
			if !ok {
				// 缓冲区已关闭或 context 取消
				return
			}
			
			if data == nil {
				continue
			}
			
			// 序列化为 JSON
			jsonData, err := json.Marshal(data)
			if err != nil {
				hp.stats.RecordError(fmt.Errorf("marshal error: %w", err))
				hp.stats.RecordFailed()
				continue
			}
			
			// 发送 HTTP POST（带重试）
			success := false
			for retry := 0; retry < hp.maxRetries; retry++ {
				if err := hp.sendHTTP(jsonData); err == nil {
					success = true
					hp.stats.RecordConsumed()
					hp.mu.Lock()
					hp.sentCount++
					hp.mu.Unlock()
					break
				}
				
				// 记录重试
				if retry < hp.maxRetries-1 {
					hp.mu.Lock()
					hp.retryCount++
					hp.mu.Unlock()
					hp.stats.RecordError(fmt.Errorf("retry %d: %w", retry+1, err))
					
					// 重试前等待
					time.Sleep(hp.retryDelay)
				}
			}
			
			if !success {
				hp.stats.RecordFailed()
				hp.mu.Lock()
				hp.failedCount++
				hp.mu.Unlock()
				// 数据已丢弃（符合设计：允许丢失）
			}
		}
	}
}

// sendHTTP 发送单个 HTTP 请求
func (hp *HTTPProducer) sendHTTP(data []byte) error {
	ctx, cancel := context.WithTimeout(hp.ctx, hp.timeout)
	defer cancel()
	
	req, err := http.NewRequestWithContext(ctx, "POST", hp.targetURL, bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}
	
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "msgfwdsvr-http-producer/1.0")
	
	resp, err := hp.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("http request: %w", err)
	}
	defer resp.Body.Close()
	
	// 读取响应体（确保连接被正确关闭）
	_, _ = io.Copy(io.Discard, resp.Body)
	
	// 检查状态码
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("http status: %d", resp.StatusCode)
	}
	
	return nil
}

// IsRunning 是否正在运行
func (hp *HTTPProducer) IsRunning() bool {
	hp.mu.RLock()
	defer hp.mu.RUnlock()
	return hp.running
}

// GetStats 获取统计信息
func (hp *HTTPProducer) GetStats() map[string]interface{} {
	hp.mu.RLock()
	defer hp.mu.RUnlock()
	
	uptime := "0s"
	if !hp.startTime.IsZero() {
		uptime = time.Since(hp.startTime).String()
	}
	
	return map[string]interface{}{
		"running":      hp.running,
		"start_time":   hp.startTime.Format(time.RFC3339),
		"uptime":       uptime,
		"worker_num":   hp.workerNum,
		"target_url":   hp.targetURL,
		"sent_count":   hp.sentCount,
		"failed_count": hp.failedCount,
		"retry_count":  hp.retryCount,
	}
}

// GetWorkerNum 获取工作协程数
func (hp *HTTPProducer) GetWorkerNum() int {
	return hp.workerNum
}

// GetTargetURL 获取目标 URL
func (hp *HTTPProducer) GetTargetURL() string {
	return hp.targetURL
}

// SetTimeout 设置超时时间
func (hp *HTTPProducer) SetTimeout(timeout time.Duration) {
	hp.mu.Lock()
	defer hp.mu.Unlock()
	hp.timeout = timeout
	hp.httpClient.Timeout = timeout
}

// SetMaxRetries 设置最大重试次数
func (hp *HTTPProducer) SetMaxRetries(maxRetries int) {
	hp.mu.Lock()
	defer hp.mu.Unlock()
	hp.maxRetries = maxRetries
}

// SetRetryDelay 设置重试间隔
func (hp *HTTPProducer) SetRetryDelay(delay time.Duration) {
	hp.mu.Lock()
	defer hp.mu.Unlock()
	hp.retryDelay = delay
}

// BatchProducer 批量发送版本（预留功能）
type BatchProducer struct {
	*HTTPProducer
	batchSize    int
	batchTimeout time.Duration
	batch        []*model.RealMqttPrder01
	batchMu      sync.Mutex
	batchTimer   *time.Timer
}

// NewBatchProducer 创建批量生产者（预留）
func NewBatchProducer(
	cfg *configs.ConfigKafka2Ds,
	buf buffer.IBoundedBuffer,
	st *stats.Stats,
	batchSize int,
	batchTimeout time.Duration,
) (*BatchProducer, error) {
	base, err := NewHTTPProducer(cfg, buf, st)
	if err != nil {
		return nil, err
	}
	
	if batchSize <= 0 {
		batchSize = 10
	}
	if batchTimeout <= 0 {
		batchTimeout = 1 * time.Second
	}
	
	return &BatchProducer{
		HTTPProducer: base,
		batchSize:    batchSize,
		batchTimeout: batchTimeout,
		batch:        make([]*model.RealMqttPrder01, 0, batchSize),
	}, nil
}

// SendBatch 批量发送（预留）
func (bp *BatchProducer) SendBatch(data []*model.RealMqttPrder01) error {
	if len(data) == 0 {
		return nil
	}
	
	jsonData, err := json.Marshal(data)
	if err != nil {
		return err
	}
	
	return bp.sendHTTP(jsonData)
}
