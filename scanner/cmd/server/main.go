package main

import (
	"context"
	"encoding/json"
	"log/slog" // 🌟 引入官方结构化日志库
	"os"       // 用于退出进程和指定标准输出

	"scanner/internal/cache"
	"scanner/internal/config"
	"scanner/internal/models"
	"scanner/internal/mq"
	"scanner/internal/scanner"
	"scanner/internal/worker"

	"github.com/segmentio/kafka-go"
)

func main() {
	// 🌟 核心修改 1：全局初始化 JSON 格式的结构化日志处理器
	// 所有标准的 slog 输出都将自动转换为标准 JSON 格式并输出到控制台
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo, // 设置全局日志级别
	}))
	slog.SetDefault(logger)

	// 加载配置文件
	cfg, err := config.LoadConfig("configs/config.yaml")
	if err != nil {
		// 🌟 规范化：使用 Error 级别记录严重错误并安全退出
		slog.Error("加载配置文件失败", "error", err.Error())
		os.Exit(1)
	}

	// 初始化中间件连接与组件
	progCache := cache.NewProgressCache(cfg.Redis.Addr, cfg.Redis.Password, cfg.Redis.DB)
	producer := mq.NewResultProducer(cfg.Kafka.Brokers, cfg.Kafka.TopicResults)
	defer producer.Close()
	masscanRunner := scanner.NewMasscanRunner()

	// 开启 Worker 任务消费通道
	taskChan := make(chan models.ScanTask, 10)
	scanWorker := worker.NewScanWorker(progCache, producer, masscanRunner, taskChan)
	scanWorker.Start(2) // 启动 2 个并发 Goroutine 消费者

	// 配置 Kafka 消费者
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  []string{cfg.Kafka.Brokers},
		GroupID:  cfg.Kafka.GroupID,
		Topic:    cfg.Kafka.TopicTasks,
		MinBytes: 10e3,
		MaxBytes: 10e6,
	})
	defer reader.Close()

	// 🌟 规范化：节点启动日志，使用明确的键值对描述状态
	slog.Info("Server 节点启动成功",
		"brokers", cfg.Kafka.Brokers,
		"group_id", cfg.Kafka.GroupID,
		"topic", cfg.Kafka.TopicTasks,
	)
	slog.Info("等待接收扫描任务...")

	// 核心事件循环
	for {
		m, err := reader.ReadMessage(context.Background())
		if err != nil {
			// 🌟 规范化：从 Kafka 拉取消息异常属于系统级异常，用 Error 级别记录
			slog.Error("拉取任务消息异常", "error", err.Error())
			continue
		}

		var task models.ScanTask
		if err := json.Unmarshal(m.Value, &task); err != nil {
			// 🌟 规范化：收到无法解析的脏数据属于业务警告，用 Warn 级别记录
			slog.Warn("解析任务消息失败 (无效的 JSON 格式)",
				"error", err.Error(),
				"raw_message", string(m.Value),
			)
			continue
		}

		// 将合法的任务分发给空闲的 Worker 通道
		taskChan <- task
	}
}
