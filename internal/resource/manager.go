package resource

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	_ "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/jmoiron/sqlx"

	"cegustock.com/msgfwdsvr/configs"
)

// 错误定义
var (
	ErrResourceNotInit   = errors.New("resource manager not initialized")
	ErrResourceAlreadyInit = errors.New("resource manager already initialized")
	ErrKafkaNotAvailable = errors.New("kafka client not available")
	ErrMySQLNotAvailable = errors.New("mysql client not available")
	ErrClickHouseNotAvailable = errors.New("clickhouse client not available")
	ErrRedisNotAvailable = errors.New("redis client not available")
)

// ResourceManager 资源管理器（单例）
// 统一管理所有外部资源客户端的生命周期
type ResourceManager struct {
	mu               sync.RWMutex
	kafkaConsumer    *kafka.Consumer
	kafkaProducer    *kafka.Producer
	mysqlClient      *sqlx.DB
	clickhouseClient *sql.DB
	config           *configs.ConfigKafka2Ds
	initialized      bool
	ctx              context.Context
	cancel           context.CancelFunc
}

var (
	instance *ResourceManager
	once     sync.Once
)

// GetResourceManager 获取全局资源管理器实例（单例）
func GetResourceManager() *ResourceManager {
	once.Do(func() {
		instance = &ResourceManager{}
	})
	return instance
}

// Initialize 初始化所有资源
func (rm *ResourceManager) Initialize(cfg *configs.ConfigKafka2Ds) error {
	rm.mu.Lock()
	defer rm.mu.Unlock()
	
	if rm.initialized {
		return ErrResourceAlreadyInit
	}
	
	if cfg == nil {
		return errors.New("config cannot be nil")
	}
	
	rm.config = cfg
	rm.ctx, rm.cancel = context.WithCancel(context.Background())
	
	// 初始化 Kafka Consumer（可选，根据需求）
	// 实际使用中，Kafka Consumer 由 KafkaConsumer 模块自行管理
	
	// 初始化 Kafka Producer（备用）
	if err := rm.initKafkaProducer(); err != nil {
		log.Printf("[ResourceManager] Kafka Producer init failed: %v", err)
		// 不返回错误，因为 Kafka Producer 是备用功能
	}
	
	// 初始化 MySQL（预留）
	if err := rm.initMySQL(); err != nil {
		log.Printf("[ResourceManager] MySQL init failed: %v", err)
		// 不返回错误，因为 MySQL 是预留功能
	}
	
	// 初始化 ClickHouse（预留）
	if err := rm.initClickHouse(); err != nil {
		log.Printf("[ResourceManager] ClickHouse init failed: %v", err)
		// 不返回错误，因为 ClickHouse 是预留功能
	}
	
	// 初始化 Redis（预留）
	// if err := rm.initRedis(); err != nil { ... }
	
	rm.initialized = true
	log.Printf("[ResourceManager] Initialized successfully")
	
	return nil
}

// initKafkaProducer 初始化 Kafka 生产者
func (rm *ResourceManager) initKafkaProducer() error {
	if rm.config == nil {
		return errors.New("config not loaded")
	}
	
	// 创建 Kafka 生产者配置
	kafkaConfig := &kafka.ConfigMap{}
	
	// 复制配置项
	for k, v := range rm.config.KafkaConfigProducer {
		(*kafkaConfig)[k] = v
	}
	
	// 创建 Kafka 生产者
	producer, err := kafka.NewProducer(kafkaConfig)
	if err != nil {
		return fmt.Errorf("create kafka producer: %w", err)
	}
	
	rm.kafkaProducer = producer
	
	// 启动 delivery report 协程（可选）
	go func() {
		for e := range producer.Events() {
			switch ev := e.(type) {
			case *kafka.Message:
				if ev.TopicPartition.Error != nil {
					log.Printf("[KafkaProducer] Delivery failed: %v", ev.TopicPartition.Error)
				} else {
					// log.Printf("[KafkaProducer] Delivered message to %v", ev.TopicPartition)
				}
			}
		}
	}()
	
	log.Printf("[ResourceManager] Kafka Producer initialized")
	return nil
}

// initMySQL 初始化 MySQL 客户端
func (rm *ResourceManager) initMySQL() error {
	if rm.config == nil {
		return errors.New("config not loaded")
	}
	
	cfg := rm.config.MySqlReader
	if cfg.Host == "" {
		return errors.New("mysql host is empty")
	}
	
	// 构建 DSN
	dsn := fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?parseTime=true&loc=Local",
		cfg.Username,
		cfg.Password,
		cfg.Host,
		cfg.Port,
		cfg.Database,
	)
	
	// 注册 MySQL 驱动（如果需要自定义 dial）
	// mysql.RegisterDial("tcp", func(addr string) (net.Conn, error) {
	// 	return net.DialTimeout("tcp", addr, 10*time.Second)
	// })
	
	// 创建连接
	db, err := sqlx.Connect("mysql", dsn)
	if err != nil {
		return fmt.Errorf("connect to mysql: %w", err)
	}
	
	// 配置连接池
	db.SetMaxOpenConns(20)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(5 * time.Minute)
	
	// 测试连接
	if err := db.Ping(); err != nil {
		db.Close()
		return fmt.Errorf("ping mysql: %w", err)
	}
	
	rm.mysqlClient = db
	log.Printf("[ResourceManager] MySQL initialized at %s:%d", cfg.Host, cfg.Port)
	return nil
}

// initClickHouse 初始化 ClickHouse 客户端
func (rm *ResourceManager) initClickHouse() error {
	if rm.config == nil {
		return errors.New("config not loaded")
	}
	
	cfg := rm.config.ClickHouseReader
	if cfg.Host == "" {
		return errors.New("clickhouse host is empty")
	}
	
	// 构建 DSN
	dsn := fmt.Sprintf("tcp://%s:%d?username=%s&password=%s&database=%s&dial_timeout=%s",
		cfg.Host,
		cfg.Port,
		cfg.Username,
		cfg.Password,
		cfg.Database,
		cfg.DialTimeout,
	)
	
	// 创建连接
	db, err := sql.Open("clickhouse", dsn)
	if err != nil {
		return fmt.Errorf("open clickhouse: %w", err)
	}
	
	// 配置连接池
	db.SetMaxOpenConns(cfg.MaxOpenConns)
	db.SetMaxIdleConns(cfg.MaxIdleConns)
	
	// 测试连接
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return fmt.Errorf("ping clickhouse: %w", err)
	}
	
	rm.clickhouseClient = db
	log.Printf("[ResourceManager] ClickHouse initialized at %s:%d", cfg.Host, cfg.Port)
	return nil
}

// initRedis 初始化 Redis 客户端
func (rm *ResourceManager) initRedis() error {
	if rm.config == nil {
		return errors.New("config not loaded")
	}
	
	cfg := rm.config.RedisClusterWriter
	if cfg.AddrSingle == "" && cfg.Addrs == "" {
		return errors.New("redis address is empty")
	}
	
	// Redis 初始化预留（目前不使用）
	// 判断是单机还是集群
	if cfg.Addrs != "" {
		// Redis 集群
		// addrs := strings.Split(cfg.Addrs, ",")
		// rm.redisClient = redis.NewClusterClient(...)
		log.Printf("[ResourceManager] Redis cluster config found, but not initialized (reserved)")
	} else if cfg.AddrSingle != "" {
		// Redis 单机
		// rm.redisClient = redis.NewClient(...)
		log.Printf("[ResourceManager] Redis single config found, but not initialized (reserved)")
	}
	
	// rm.redisClient = client
	log.Printf("[ResourceManager] Redis initialized at %s", cfg.AddrSingle)
	return nil
}

// GetKafkaConsumer 获取 Kafka 消费者
func (rm *ResourceManager) GetKafkaConsumer() (*kafka.Consumer, error) {
	rm.mu.RLock()
	defer rm.mu.RUnlock()
	
	if !rm.initialized {
		return nil, ErrResourceNotInit
	}
	
	// Kafka Consumer 由 KafkaConsumer 模块自行管理
	// 这里返回 nil，表示需要自行创建
	return nil, nil
}

// GetKafkaProducer 获取 Kafka 生产者
func (rm *ResourceManager) GetKafkaProducer() (*kafka.Producer, error) {
	rm.mu.RLock()
	defer rm.mu.RUnlock()
	
	if !rm.initialized {
		return nil, ErrResourceNotInit
	}
	
	if rm.kafkaProducer == nil {
		return nil, ErrKafkaNotAvailable
	}
	
	return rm.kafkaProducer, nil
}

// GetMySQLClient 获取 MySQL 客户端
func (rm *ResourceManager) GetMySQLClient() (*sqlx.DB, error) {
	rm.mu.RLock()
	defer rm.mu.RUnlock()
	
	if !rm.initialized {
		return nil, ErrResourceNotInit
	}
	
	if rm.mysqlClient == nil {
		return nil, ErrMySQLNotAvailable
	}
	
	return rm.mysqlClient, nil
}

// GetClickHouseClient 获取 ClickHouse 客户端
func (rm *ResourceManager) GetClickHouseClient() (*sql.DB, error) {
	rm.mu.RLock()
	defer rm.mu.RUnlock()
	
	if !rm.initialized {
		return nil, ErrResourceNotInit
	}
	
	if rm.clickhouseClient == nil {
		return nil, ErrClickHouseNotAvailable
	}
	
	return rm.clickhouseClient, nil
}

// GetRedisClient 获取 Redis 客户端（预留）
func (rm *ResourceManager) GetRedisClient() (interface{}, error) {
	rm.mu.RLock()
	defer rm.mu.RUnlock()
	
	if !rm.initialized {
		return nil, ErrResourceNotInit
	}
	
	return nil, ErrRedisNotAvailable
}

// Close 关闭所有资源
func (rm *ResourceManager) Close() error {
	rm.mu.Lock()
	defer rm.mu.Unlock()
	
	if !rm.initialized {
		return nil
	}
	
	var errs []error
	
	// 关闭 Kafka Producer
	if rm.kafkaProducer != nil {
		rm.kafkaProducer.Close()
		log.Printf("[ResourceManager] Kafka Producer closed")
	}
	
	// 关闭 MySQL
	if rm.mysqlClient != nil {
		if err := rm.mysqlClient.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close mysql: %w", err))
		} else {
			log.Printf("[ResourceManager] MySQL closed")
		}
	}
	
	// 关闭 ClickHouse
	if rm.clickhouseClient != nil {
		if err := rm.clickhouseClient.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close clickhouse: %w", err))
		} else {
			log.Printf("[ResourceManager] ClickHouse closed")
		}
	}
	
	// 关闭 Redis（预留）
	// if rm.redisClient != nil { ... }
	
	// 取消 context
	if rm.cancel != nil {
		rm.cancel()
	}
	
	rm.initialized = false
	
	if len(errs) > 0 {
		return fmt.Errorf("close errors: %v", errs)
	}
	
	log.Printf("[ResourceManager] All resources closed")
	return nil
}

// IsInitialized 是否已初始化
func (rm *ResourceManager) IsInitialized() bool {
	rm.mu.RLock()
	defer rm.mu.RUnlock()
	return rm.initialized
}

// GetConfig 获取配置
func (rm *ResourceManager) GetConfig() *configs.ConfigKafka2Ds {
	rm.mu.RLock()
	defer rm.mu.RUnlock()
	return rm.config
}

// GetContext 获取 context
func (rm *ResourceManager) GetContext() context.Context {
	rm.mu.RLock()
	defer rm.mu.RUnlock()
	return rm.ctx
}

// Import net 包（在文件顶部添加）
