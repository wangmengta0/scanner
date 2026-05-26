package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"time"

	"scanner/internal/config"
	"scanner/internal/models"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
)

func main() {
	// 1. 设置 flag
	flagTarget := flag.String("target", "", "目标 IP 或网段 (例如 192.168.1.0/24)")
	flagPorts := flag.String("ports", "", "要扫描的端口 (例如 80,443)")
	flagRate := flag.Int("rate", 0, "扫描发包速率 (例如 200)")
	flagCount := flag.Int("count", 1, "一次性批量下发的任务数 (专用于测试分布式负载均衡)") // 🌟 新增测试参数
	configFile := flag.String("config", "configs/config.yaml", "配置文件路径")
	flag.Parse()

	// 2. 加载与合并配置文件 (逻辑保持不变)
	cfg, err := config.LoadConfig(*configFile)
	if err != nil {
		log.Fatalf("无法加载配置文件 %s: %v", *configFile, err)
	}

	configChanged := false
	if *flagTarget != "" && *flagTarget != cfg.Task.Target {
		cfg.Task.Target = *flagTarget
		configChanged = true
	}
	if *flagPorts != "" && *flagPorts != cfg.Task.Ports {
		cfg.Task.Ports = *flagPorts
		configChanged = true
	}
	if *flagRate > 0 && *flagRate != cfg.Task.Rate {
		cfg.Task.Rate = *flagRate
		configChanged = true
	}

	if cfg.Task.Target == "" || cfg.Task.Ports == "" {
		log.Fatal("❌ 错误：目标IP和端口不能为空！")
	}

	if configChanged {
		if err := config.SaveConfig(*configFile, cfg); err != nil {
			log.Printf("⚠️ 警告：参数回写配置文件失败: %v", err)
		} else {
			fmt.Printf("📝 最新参数已成功保存至 %s\n", *configFile)
		}
	}

	// 3. 配置 Kafka 投递员
	writer := &kafka.Writer{
		Addr:     kafka.TCP(cfg.Kafka.Brokers),
		Topic:    cfg.Kafka.TopicTasks,
		Balancer: &kafka.RoundRobin{}, // 强制使用轮询策略
	}
	defer writer.Close()

	// ==========================================
	// 🌟 核心修改：在同一个内存生命周期内，循环下发任务
	// 这样 RoundRobin 的计数器就会不断累加，实现完美的 0,1,0,1 分发
	// ==========================================
	fmt.Printf("\n==== 🚀 开始批量下发 %d 个扫描任务 ====\n", *flagCount)

	for i := 1; i <= *flagCount; i++ {
		task := models.ScanTask{
			TaskID: uuid.New().String(),
			Target: cfg.Task.Target,
			Ports:  cfg.Task.Ports,
			Rate:   cfg.Task.Rate,
		}

		// 如果是为了测试并发，动态修改一下 Target 的网段，方便在 Server 日志里一眼区分
		if *flagCount > 1 {
			task.Target = fmt.Sprintf("192.168.%d.0/24", i)
		}

		taskBytes, err := json.Marshal(task)
		if err != nil {
			log.Fatalf("任务序列化失败: %v", err)
		}

		err = writer.WriteMessages(context.Background(),
			kafka.Message{
				Value: taskBytes,
			},
		)
		if err != nil {
			log.Fatalf("投递任务到 Kafka 失败: %v", err)
		}

		// 截取 UUID 前 8 位方便展示
		fmt.Printf("✅ 任务 %d (TaskID: %s...) 已投递 -> Target: %s\n", i, task.TaskID[:8], task.Target)
		time.Sleep(100 * time.Millisecond)
	}
	fmt.Println("=================================")
}
