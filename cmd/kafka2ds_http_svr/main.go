package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"cegustock.com/msgfwdsvr/internal/model"
)

var (
	port        = flag.Int("port", 19083, "HTTP server port")
	showRaw     = flag.Bool("raw", false, "Show raw JSON instead of formatted output")
	maxCount    = flag.Int("count", 0, "Stop after receiving N messages (0 = unlimited)")
	showStats   = flag.Bool("stats", true, "Show periodic statistics")
)

var (
	receivedCount int64
	errorCount    int64
	startTime     time.Time
)

func main() {
	flag.Parse()
	
	startTime = time.Now()
	
	log.Printf("===========================================")
	log.Printf("  Kafka2DS HTTP Test Server")
	log.Printf("===========================================")
	log.Printf("  Port: %d", *port)
	log.Printf("  Raw Output: %v", *showRaw)
	log.Printf("  Max Count: %d", *maxCount)
	log.Printf("  Show Stats: %v", *showStats)
	log.Printf("===========================================")
	log.Printf("  Listening on http://localhost:%d", *port)
	log.Printf("  Press Ctrl+C to stop")
	log.Printf("===========================================")
	
	// 注册 HTTP 处理函数
	http.HandleFunc("/", handlePost)
	http.HandleFunc("/health", handleHealth)
	http.HandleFunc("/stats", handleStats)
	
	// 创建 HTTP 服务器
	server := &http.Server{
		Addr:         fmt.Sprintf(":%d", *port),
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
	}
	
	// 启动统计输出
	if *showStats {
		go printPeriodicStats()
	}
	
	// 启动服务器
	go func() {
		log.Printf("HTTP server starting...")
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("HTTP server failed: %v", err)
		}
	}()
	
	// 等待退出信号
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	<-sigChan
	
	log.Printf("\nReceived shutdown signal...")
	
	// 优雅关闭
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	
	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("Server shutdown error: %v", err)
	}
	
	// 输出最终统计
	printFinalStats()
	
	log.Printf("Server stopped gracefully")
}

// handlePost 处理 POST 请求
func handlePost(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	
	// 读取请求体
	body, err := io.ReadAll(r.Body)
	if err != nil {
		atomic.AddInt64(&errorCount, 1)
		log.Printf("[ERROR] Failed to read body: %v", err)
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	defer r.Body.Close()
	
	// 计数
	msgCount := atomic.AddInt64(&receivedCount, 1)
	
	// 解析 Protobuf 数据
	data := &model.RealMqttPrder01{}
	if err := json.Unmarshal(body, data); err != nil {
		atomic.AddInt64(&errorCount, 1)
		log.Printf("[ERROR] Failed to unmarshal: %v", err)
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	
	// 输出到终端
	if *showRaw {
		fmt.Printf("[%06d] %s\n", msgCount, string(body))
	} else {
		printMessage(msgCount, data)
	}
	
	// 检查是否达到最大数量
	if *maxCount > 0 && msgCount >= int64(*maxCount) {
		log.Printf("Reached maximum count (%d), exiting...", *maxCount)
		go func() {
			time.Sleep(1 * time.Second)
			syscall.Kill(os.Getpid(), syscall.SIGTERM)
		}()
	}
	
	// 返回成功响应
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	fmt.Fprintf(w, `{"code":0,"message":"success","received":%d}`, msgCount)
}

// handleHealth 健康检查接口
func handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	fmt.Fprintf(w, `{"status":"healthy","uptime":"%s"}`, time.Since(startTime).String())
}

// handleStats 统计信息接口
func handleStats(w http.ResponseWriter, r *http.Request) {
	msgCount := atomic.LoadInt64(&receivedCount)
	errors := atomic.LoadInt64(&errorCount)
	uptime := time.Since(startTime)
	
	rps := float64(0)
	if uptime.Seconds() > 0 {
		rps = float64(msgCount) / uptime.Seconds()
	}
	
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	fmt.Fprintf(w, `{"received":%d,"errors":%d,"uptime":"%s","rps":%.2f}`, msgCount, errors, uptime.String(), rps)
}

// printMessage 格式化输出消息
func printMessage(count int64, data *model.RealMqttPrder01) {
	fmt.Printf("\n")
	fmt.Printf("┌─────────────────────────────────────────────────────────────┐\n")
	fmt.Printf("│ Message #%06d                                          │\n", count)
	fmt.Printf("├─────────────────────────────────────────────────────────────┤\n")
	fmt.Printf("│ Stock: %-12s (%s)                               │\n", data.Name, data.Label)
	fmt.Printf("│ Time: %s                                     │\n", time.Unix(data.Time, 0).Format("2006-01-02 15:04:05"))
	fmt.Printf("├─────────────────────────────────────────────────────────────┤\n")
	fmt.Printf("│ Price: O=%.2f H=%.2f L=%.2f C=%.2f Last=%.2f         │\n", 
		data.Open, data.High, data.Low, data.Close, data.Last)
	fmt.Printf("│ Change: %+.2f%% (%.2f)                                     │\n", data.Change, data.Change)
	fmt.Printf("├─────────────────────────────────────────────────────────────┤\n")
	fmt.Printf("│ Volume: %.0f  Amount: %.0f  InVol: %.0f               │\n", 
		data.Volume, data.Amount, data.InVol)
	fmt.Printf("├─────────────────────────────────────────────────────────────┤\n")
	if len(data.Pricesell) > 0 {
		fmt.Printf("│ Sell: ")
		for i := 0; i < len(data.Pricesell) && i < 5; i++ {
			fmt.Printf("%.2f(%.0f) ", data.Pricesell[i], data.Volsell[i])
		}
		fmt.Printf("                                       │\n")
	}
	if len(data.Pricebuy) > 0 {
		fmt.Printf("│ Buy:  ")
		for i := 0; i < len(data.Pricebuy) && i < 5; i++ {
			fmt.Printf("%.2f(%.0f) ", data.Pricebuy[i], data.Volbuy[i])
		}
		fmt.Printf("                                       │\n")
	}
	fmt.Printf("├─────────────────────────────────────────────────────────────┤\n")
	fmt.Printf("│ WeiBi: %+.2f%%  LiangBi: %.2f  IsBuy: %d              │\n", 
		data.WeiBi, data.LiangBi, data.IsBuy)
	fmt.Printf("│ LimitUp: %.2f  LimitDown: %.2f                          │\n", 
		data.LimitUp, data.LimitDown)
	fmt.Printf("└─────────────────────────────────────────────────────────────┘\n")
}

// printPeriodicStats 定期输出统计
func printPeriodicStats() {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	
	for range ticker.C {
		msgCount := atomic.LoadInt64(&receivedCount)
		errors := atomic.LoadInt64(&errorCount)
		uptime := time.Since(startTime)
		
		rps := float64(0)
		if uptime.Seconds() > 0 {
			rps = float64(msgCount) / uptime.Seconds()
		}
		
		log.Printf("[STATS] Received: %d, Errors: %d, RPS: %.2f, Uptime: %s", 
			msgCount, errors, rps, uptime.String())
	}
}

// printFinalStats 输出最终统计
func printFinalStats() {
	msgCount := atomic.LoadInt64(&receivedCount)
	errors := atomic.LoadInt64(&errorCount)
	uptime := time.Since(startTime)
	
	rps := float64(0)
	if uptime.Seconds() > 0 {
		rps = float64(msgCount) / uptime.Seconds()
	}
	
	fmt.Printf("\n")
	fmt.Printf("===========================================\n")
	fmt.Printf("  Final Statistics\n")
	fmt.Printf("===========================================\n")
	fmt.Printf("  Total Received: %d\n", msgCount)
	fmt.Printf("  Errors: %d\n", errors)
	fmt.Printf("  Uptime: %s\n", uptime.String())
	fmt.Printf("  Messages/sec: %.2f\n", rps)
	fmt.Printf("===========================================\n")
}
