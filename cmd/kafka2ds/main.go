package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"cegustock.com/msgfwdsvr/configs"
	"cegustock.com/msgfwdsvr/internal/buffer"
	"cegustock.com/msgfwdsvr/internal/consumer"
	"cegustock.com/msgfwdsvr/internal/producer"
	"cegustock.com/msgfwdsvr/internal/resource"
	"cegustock.com/msgfwdsvr/internal/stats"
)

const (
	// 默认缓冲区容量
	DefaultBufferCapacity = 10000
	
	// 统计上报间隔
	StatsReportInterval = 10 * time.Second
	
	// 优雅关闭超时
	ShutdownTimeout = 30 * time.Second
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lshortfile)
	log.Println("[MAIN] Starting msgfwdsvr...")
	
	// 1. 加载配置
	log.Println("[MAIN] Loading configuration...")
	cfg := configs.GetInstance_Kafka2Ds("./configs/config_kafka2ds.json")
	log.Printf("[MAIN] Config loaded from: %s", cfg.CfgPath)
	log.Printf("[MAIN] Kafka Topic: %s, Partitions: %d", cfg.KafkaTopic_Consumer, cfg.KafkaPartitionNum_Consumer)
	log.Printf("[MAIN] HTTP Producer URL: %s", cfg.Http_Producer)
	log.Printf("[MAIN] Worker Num: %d", cfg.WorkerNum)
	
	// 2. 初始化资源管理器
	log.Println("[MAIN] Initializing resource manager...")
	rm := resource.GetResourceManager()
	if err := rm.Initialize(cfg); err != nil {
		log.Printf("[MAIN] Warning: Resource manager init failed: %v", err)
		// 继续运行，因为资源管理器主要是预留功能
	}
	
	// 3. 创建有界缓冲区
	log.Println("[MAIN] Creating bounded buffer...")
	buf := buffer.NewBoundedBuffer(DefaultBufferCapacity)
	log.Printf("[MAIN] Bounded buffer created with capacity: %d", DefaultBufferCapacity)
	
	// 4. 创建统计监控
	log.Println("[MAIN] Creating stats monitor...")
	st := stats.NewStats()
	
	// 5. 创建并启动 Kafka Consumer
	log.Println("[MAIN] Creating Kafka consumer...")
	kafkaCons, err := consumer.NewKafkaConsumer(cfg, buf, st)
	if err != nil {
		log.Fatalf("[MAIN] Failed to create Kafka consumer: %v", err)
	}
	
	log.Println("[MAIN] Starting Kafka consumer...")
	if err := kafkaCons.Start(); err != nil {
		log.Fatalf("[MAIN] Failed to start Kafka consumer: %v", err)
	}
	log.Printf("[MAIN] Kafka consumer started (topic=%s, partitions=%d)", 
		kafkaCons.GetTopic(), kafkaCons.GetPartitionNum())
	
	// 6. 创建并启动 HTTP Producer
	log.Println("[MAIN] Creating HTTP producer...")
	httpProd, err := producer.NewHTTPProducer(cfg, buf, st)
	if err != nil {
		log.Fatalf("[MAIN] Failed to create HTTP producer: %v", err)
	}
	
	log.Println("[MAIN] Starting HTTP producer...")
	if err := httpProd.Start(); err != nil {
		log.Fatalf("[MAIN] Failed to start HTTP producer: %v", err)
	}
	log.Printf("[MAIN] HTTP producer started (url=%s, workers=%d)", 
		httpProd.GetTargetURL(), httpProd.GetWorkerNum())
	
	// 7. 启动统计上报
	log.Println("[MAIN] Starting stats reporter...")
	ctx, cancel := context.WithCancel(context.Background())
	go st.Report(ctx, StatsReportInterval)
	
	// 8. 等待退出信号
	log.Println("[MAIN] Waiting for exit signal...")
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	
	sig := <-sigChan
	log.Printf("[MAIN] Received signal: %v, starting graceful shutdown...", sig)
	
	// 9. 优雅关闭
	log.Println("[MAIN] Stopping HTTP producer...")
	httpProd.Stop()
	log.Println("[MAIN] HTTP producer stopped")
	
	log.Println("[MAIN] Stopping Kafka consumer...")
	kafkaCons.Stop()
	log.Println("[MAIN] Kafka consumer stopped")
	
	log.Println("[MAIN] Closing bounded buffer...")
	buf.Close()
	log.Println("[MAIN] Bounded buffer closed")
	
	log.Println("[MAIN] Stopping stats reporter...")
	cancel()
	
	// 等待缓冲区清空或超时
	timeout := time.After(ShutdownTimeout)
	ticker := time.Tick(100 * time.Millisecond)
	waiting := true
	for waiting {
		select {
		case <-timeout:
			log.Printf("[MAIN] Shutdown timeout reached")
			waiting = false
		case <-ticker:
			if buf.Len() == 0 {
				log.Printf("[MAIN] Buffer emptied")
				waiting = false
			} else {
				log.Printf("[MAIN] Waiting for buffer to empty, remaining: %d", buf.Len())
			}
		}
	}
	
	// 10. 关闭资源管理器
	log.Println("[MAIN] Closing resource manager...")
	if err := rm.Close(); err != nil {
		log.Printf("[MAIN] Warning: Resource manager close failed: %v", err)
	}
	
	// 11. 输出最终统计
	snapshot := st.GetSnapshot()
	log.Printf("[MAIN] ===== Final Statistics =====")
	log.Printf("[MAIN] Produced: %d (%.2f/s)", snapshot.ProducedCount, snapshot.ProduceRate)
	log.Printf("[MAIN] Consumed: %d (%.2f/s)", snapshot.ConsumedCount, snapshot.ConsumeRate)
	log.Printf("[MAIN] Dropped: %d (%.2f%%)", snapshot.DroppedCount, snapshot.DropRate)
	log.Printf("[MAIN] Failed: %d (%.2f%%)", snapshot.FailedCount, 100-snapshot.SuccessRate)
	log.Printf("[MAIN] Avg Latency: %.2f ms", snapshot.AvgLatency)
	log.Printf("[MAIN] Uptime: %s", snapshot.Uptime)
	log.Printf("[MAIN] ===========================")
	
	log.Println("[MAIN] msgfwdsvr stopped gracefully")
}
