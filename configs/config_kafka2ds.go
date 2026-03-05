package configs

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/fsnotify/fsnotify" // 用于热更新（可选）
)

// AppConfig 全局配置结构体（根据实际配置文件调整）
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
		Level string `json:"level"` // 日志级别（如 "info", "debug"）
	} `json:"log"`
	CfgPath string
}

var (
	instance_Kafka2Ds *ConfigKafka2Ds // 全局配置实例
	once_Kafka2Ds     sync.Once       // 保证单例初始化只执行一次
	mu_Kafka2Ds       sync.RWMutex    // 读写锁（用于热更新时保护配置）
)

// GetInstance 获取全局配置实例（单例）
func GetInstance_Kafka2Ds(configPath string) *ConfigKafka2Ds {
	once_Kafka2Ds.Do(func() {
		// 首次调用时加载配置
		instance_Kafka2Ds = loadConfig_Kafka2Ds(configPath)
		// 启动热更新监控（可选）
		// go watchConfigChanges(cfgPath)
	})
	return instance_Kafka2Ds
}

// loadConfig 加载配置文件（私有方法）
func loadConfig_Kafka2Ds(configPath string) *ConfigKafka2Ds {
	// 配置文件路径（支持环境变量覆盖，默认使用 ./configs/app.json）
	// configPath := getConfigPath()

	// 读取文件内容
	data, err := os.ReadFile(configPath)
	if err != nil {
		panic(fmt.Sprintf("加载配置文件失败: %v（路径: %s）", err, configPath))
	}

	// 解析 JSON 到结构体
	var cfg ConfigKafka2Ds
	if err := json.Unmarshal(data, &cfg); err != nil {
		panic(fmt.Sprintf("解析配置文件失败: %v（路径: %s）", err, configPath))
	}
	cfg.CfgPath = configPath

	// 配置校验（示例：检查 Kafka Brokers 是否为空）
	// if len(cfg.Kafka.Brokers) == 0 {
	// 	panic("Kafka Brokers 不能为空")
	// }

	return &cfg
}

// getConfigPath 获取配置文件路径（支持环境变量） unused
func getConfigPath_Kafka2Ds() string {
	// 从环境变量获取路径（如 export CONFIG_PATH=./my_config.json）
	envPath := os.Getenv("CONFIG_PATH")
	if envPath != "" {
		return envPath
	}
	// 默认路径
	return filepath.Join(".", "configs", "config_calcuavgs.json")
}

// watchConfigChanges 监控配置文件变化并重新加载（热更新） unused
func watchConfigChanges_Kafka2Ds(configPath string) {
	// configPath := getConfigPath()
	dir := filepath.Dir(configPath)

	// 创建文件监控器
	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		log.Printf("创建文件监控器失败: %v", err)
		return
	}
	defer watcher.Close()

	// 监控配置文件所在目录
	if err := watcher.Add(dir); err != nil {
		log.Printf("监控目录失败: %v（目录: %s）", err, dir)
		return
	}

	log.Printf("开始监控配置文件变化: %s", configPath)

	// 监听事件
	for {
		select {
		case event, ok := <-watcher.Events:
			if !ok {
				return
			}
			// 仅处理配置文件的写入事件
			if event.Name == configPath && event.Op&fsnotify.Write == fsnotify.Write {
				log.Println("检测到配置文件修改，重新加载...")
				mu_Kafka2Ds.Lock()                                    // 加写锁（防止并发访问）
				*instance_Kafka2Ds = *loadConfig_Kafka2Ds(configPath) // 重新加载配置
				mu_Kafka2Ds.Unlock()                                  // 释放写锁
				log.Println("配置文件重新加载完成")
			}
		case err, ok := <-watcher.Errors:
			if !ok {
				return
			}
			log.Printf("文件监控错误: %v", err)
		}
	}
}
