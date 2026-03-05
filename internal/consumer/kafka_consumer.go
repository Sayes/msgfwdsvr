package consumer

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"google.golang.org/protobuf/proto"

	"cegustock.com/msgfwdsvr/configs"
	"cegustock.com/msgfwdsvr/internal/buffer"
	"cegustock.com/msgfwdsvr/internal/model"
	"cegustock.com/msgfwdsvr/internal/stats"
)

// 错误定义
var (
	ErrConsumerNotStarted = errors.New("kafka consumer not started")
	ErrConsumerStopped    = errors.New("kafka consumer stopped")
	ErrInvalidConfig      = errors.New("invalid configuration")
	ErrKafkaConnection    = errors.New("failed to connect to Kafka")
)

// KafkaConsumer Kafka 消费者（生产者角色）
type KafkaConsumer struct {
	config     *configs.ConfigKafka2Ds
	buffer     buffer.IBoundedBuffer
	stats      *stats.Stats
	consumer   *kafka.Consumer
	topic      string
	partitions []int32
	workerNum  int
	pollTimeout time.Duration
	
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	
	mu        sync.RWMutex
	running   bool
	startTime time.Time
	
	// 统计信息
	messageCount int64
	errorCount   int64
}

// KafkaConsumerConfig Kafka 消费者配置
type KafkaConsumerConfig struct {
	Topic       string        `json:"topic"`
	Partitions  []int32       `json:"partitions"`
	WorkerNum   int           `json:"worker_num"`
	PollTimeout time.Duration `json:"poll_timeout"`
}

// NewKafkaConsumer 创建 Kafka 消费者
func NewKafkaConsumer(
	cfg *configs.ConfigKafka2Ds,
	buf buffer.IBoundedBuffer,
	st *stats.Stats,
) (*KafkaConsumer, error) {
	if cfg == nil {
		return nil, ErrInvalidConfig
	}
	if buf == nil {
		return nil, errors.New("buffer cannot be nil")
	}
	if st == nil {
		return nil, errors.New("stats cannot be nil")
	}
	
	// 从配置读取 Topic
	topic := cfg.KafkaTopic_Consumer
	if topic == "" {
		return nil, errors.New("kafka_consumer.topic is empty in config")
	}
	
	// 从配置读取分区数
	partitionNum := cfg.KafkaPartitionNum_Consumer
	if partitionNum <= 0 {
		partitionNum = 10 // 默认 10 个分区
	}
	
	// 创建分区列表
	partitions := make([]int32, partitionNum)
	for i := 0; i < partitionNum; i++ {
		partitions[i] = int32(i)
	}
	
	// 创建 Kafka 消费者配置
	kafkaConfig := &kafka.ConfigMap{}
	
	// 复制配置项
	for k, v := range cfg.KafkaConfigConsumer {
		(*kafkaConfig)[k] = v
	}
	
	// 设置必要的配置
	if (*kafkaConfig)["group.id"] == nil {
		// 如果没有配置 group.id，使用 client.id 作为 group.id
		if clientID := (*kafkaConfig)["client.id"]; clientID != nil {
			(*kafkaConfig)["group.id"] = clientID
		} else {
			(*kafkaConfig)["group.id"] = "msgfwdsvr-consumer-group"
		}
	}
	
	// 创建 Kafka 消费者
	consumer, err := kafka.NewConsumer(kafkaConfig)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrKafkaConnection, err)
	}
	
	return &KafkaConsumer{
		config:      cfg,
		buffer:      buf,
		stats:       st,
		consumer:    consumer,
		topic:       topic,
		partitions:  partitions,
		workerNum:   partitionNum, // 每个分区一个协程
		pollTimeout: 100 * time.Millisecond,
		running:     false,
	}, nil
}

// Start 启动 Kafka 消费者
func (kc *KafkaConsumer) Start() error {
	kc.mu.Lock()
	defer kc.mu.Unlock()
	
	if kc.running {
		return errors.New("kafka consumer already running")
	}
	
	// 订阅主题
	err := kc.consumer.SubscribeTopics([]string{kc.topic}, nil)
	if err != nil {
		return fmt.Errorf("subscribe to topic failed: %w", err)
	}
	
	// 创建 context
	kc.ctx, kc.cancel = context.WithCancel(context.Background())
	kc.startTime = time.Now()
	kc.running = true
	
	// 为每个分区启动消费协程
	// 注意：confluent-kafka-go 会自动处理分区分配
	// 这里我们启动多个协程，但实际消费由 Kafka 消费者组管理
	for i := 0; i < kc.workerNum; i++ {
		kc.wg.Add(1)
		go kc.consumeWorker(i)
	}
	
	log.Printf("[KafkaConsumer] Started consuming from topic '%s' with %d workers", kc.topic, kc.workerNum)
	
	return nil
}

// Stop 停止 Kafka 消费者
func (kc *KafkaConsumer) Stop() {
	kc.mu.Lock()
	if !kc.running {
		kc.mu.Unlock()
		return
	}
	kc.running = false
	kc.mu.Unlock()
	
	// 取消 context
	if kc.cancel != nil {
		kc.cancel()
	}
	
	// 等待所有协程结束
	kc.wg.Wait()
	
	// 关闭 Kafka 消费者
	if kc.consumer != nil {
		kc.consumer.Close()
	}
	
	log.Printf("[KafkaConsumer] Stopped. Total messages: %d, Errors: %d", kc.messageCount, kc.errorCount)
}

// consumeWorker 单个工作协程
func (kc *KafkaConsumer) consumeWorker(id int) {
	defer kc.wg.Done()
	
	for {
		select {
		case <-kc.ctx.Done():
			return
		default:
			// Poll 消息
			ev := kc.consumer.Poll(int(kc.pollTimeout.Milliseconds()))
			if ev == nil {
				continue
			}
			
			switch e := ev.(type) {
			case *kafka.Message:
				// 处理消息
				kc.handleMessage(e)
				
			case kafka.Error:
				// 处理错误
				kc.handleError(e)
				
			case *kafka.Stats:
				// Kafka 统计信息（可选）
				// log.Printf("[KafkaConsumer] Stats: %s", e.String())
				
			default:
				// 忽略其他事件
			}
		}
	}
}

// handleMessage 处理单条消息
func (kc *KafkaConsumer) handleMessage(msg *kafka.Message) {
	// 解析 Protobuf 消息
	data := &model.RealMqttPrder01{}
	if err := proto.Unmarshal(msg.Value, data); err != nil {
		kc.stats.RecordError(fmt.Errorf("unmarshal error: %w", err))
		kc.mu.Lock()
		kc.errorCount++
		kc.mu.Unlock()
		log.Printf("[KafkaConsumer] Failed to unmarshal message: %v", err)
		return
	}
	
	// 推送到缓冲区（满时自动丢弃最旧数据）
	if !kc.buffer.Push(data) {
		// 缓冲区已关闭
		log.Printf("[KafkaConsumer] Buffer closed, dropping message")
		return
	}
	
	// 记录统计
	kc.stats.RecordProduced()
	kc.mu.Lock()
	kc.messageCount++
	kc.mu.Unlock()
	
	// 手动提交 offset（如果配置为手动提交）
	enableAutoCommit := false
	if val, ok := kc.config.KafkaConfigConsumer["enable.auto.commit"]; ok {
		if b, ok := val.(bool); ok {
			enableAutoCommit = b
		}
	}
	
	if !enableAutoCommit {
		// 手动提交 offset
		_, err := kc.consumer.CommitMessage(msg)
		if err != nil {
			kc.stats.RecordError(fmt.Errorf("commit error: %w", err))
			log.Printf("[KafkaConsumer] Failed to commit offset: %v", err)
		}
	}
}

// handleError 处理错误
func (kc *KafkaConsumer) handleError(err kafka.Error) {
	kc.stats.RecordError(err)
	kc.mu.Lock()
	kc.errorCount++
	kc.mu.Unlock()
	
	// 根据错误类型处理
	if err.Code() == kafka.ErrAllBrokersDown {
		log.Printf("[KafkaConsumer] All brokers down! %v", err)
		// 可以选择重试或退出
	} else if err.Code() == kafka.ErrUnknownTopicOrPart {
		log.Printf("[KafkaConsumer] Unknown topic or partition: %v", err)
	} else {
		log.Printf("[KafkaConsumer] Kafka error: %v", err)
	}
}

// IsRunning 是否正在运行
func (kc *KafkaConsumer) IsRunning() bool {
	kc.mu.RLock()
	defer kc.mu.RUnlock()
	return kc.running
}

// GetStats 获取统计信息
func (kc *KafkaConsumer) GetStats() map[string]interface{} {
	kc.mu.RLock()
	defer kc.mu.RUnlock()
	
	uptime := "0s"
	if !kc.startTime.IsZero() {
		uptime = time.Since(kc.startTime).String()
	}
	
	return map[string]interface{}{
		"running":       kc.running,
		"start_time":    kc.startTime.Format(time.RFC3339),
		"uptime":        uptime,
		"topic":         kc.topic,
		"partition_num": len(kc.partitions),
		"worker_num":    kc.workerNum,
		"message_count": kc.messageCount,
		"error_count":   kc.errorCount,
	}
}

// GetTopic 获取主题
func (kc *KafkaConsumer) GetTopic() string {
	return kc.topic
}

// GetPartitionNum 获取分区数
func (kc *KafkaConsumer) GetPartitionNum() int {
	return len(kc.partitions)
}

// GetConsumerGroupMetadata 获取消费者组元数据
func (kc *KafkaConsumer) GetConsumerGroupMetadata() *kafka.ConsumerGroupMetadata {
	if kc.consumer == nil {
		return nil
	}
	metadata, _ := kc.consumer.GetConsumerGroupMetadata()
	return metadata
}

// Pause 暂停消费
func (kc *KafkaConsumer) Pause() error {
	if kc.consumer == nil {
		return errors.New("consumer not initialized")
	}
	
	partitions := []kafka.TopicPartition{
		{Topic: &kc.topic, Partition: kafka.PartitionAny},
	}
	
	return kc.consumer.Pause(partitions)
}

// Resume 恢复消费
func (kc *KafkaConsumer) Resume() error {
	if kc.consumer == nil {
		return errors.New("consumer not initialized")
	}
	
	partitions := []kafka.TopicPartition{
		{Topic: &kc.topic, Partition: kafka.PartitionAny},
	}
	
	return kc.consumer.Resume(partitions)
}

// Seek 跳转到指定 offset（预留功能）
func (kc *KafkaConsumer) Seek(partition int32, offset int64) error {
	if kc.consumer == nil {
		return errors.New("consumer not initialized")
	}
	
	kc.consumer.Seek(kafka.TopicPartition{
		Topic:     &kc.topic,
		Partition: partition,
		Offset:    kafka.Offset(offset),
	}, 1000) // 1 秒超时
	
	return nil
}

// GetPosition 获取当前消费位置
func (kc *KafkaConsumer) GetPosition() (kafka.Offset, error) {
	if kc.consumer == nil {
		return kafka.OffsetInvalid, errors.New("consumer not initialized")
	}
	
	// 获取当前分配的分区
	assignments, err := kc.consumer.Assignment()
	if err != nil {
		return kafka.OffsetInvalid, err
	}
	
	if len(assignments) == 0 {
		return kafka.OffsetInvalid, errors.New("no partitions assigned")
	}
	
	// 返回第一个分区的 offset
	return assignments[0].Offset, nil
}
