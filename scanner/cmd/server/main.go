package main

import (
	"context"
	"encoding/json"
	"log"

	"scanner/internal/cache"
	"scanner/internal/config"
	"scanner/internal/models"
	"scanner/internal/mq"
	"scanner/internal/scanner"
	"scanner/internal/worker"

	"github.com/segmentio/kafka-go"
)

func main() {
	cfg, err := config.LoadConfig("configs/config.yaml")
	if err != nil {
		log.Fatalf("加载配置文件失败: %v", err)
	}

	progCache := cache.NewProgressCache(cfg.Redis.Addr, cfg.Redis.Password, cfg.Redis.DB)
	producer := mq.NewResultProducer(cfg.Kafka.Brokers, cfg.Kafka.TopicResults)
	defer producer.Close()
	masscanRunner := scanner.NewMasscanRunner()

	taskChan := make(chan models.ScanTask, 10)
	scanWorker := worker.NewScanWorker(progCache, producer, masscanRunner, taskChan)
	scanWorker.Start(2)

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  []string{cfg.Kafka.Brokers},
		GroupID:  cfg.Kafka.GroupID,
		Topic:    cfg.Kafka.TopicTasks,
		MinBytes: 10e3,
		MaxBytes: 10e6,
	})
	defer reader.Close()

	log.Printf("[Server] 节点启动。连接 Kafka [%s] 组 [%s]", cfg.Kafka.Brokers, cfg.Kafka.GroupID)
	log.Println("[Server] 等待任务...")

	for {
		m, err := reader.ReadMessage(context.Background())
		if err != nil {
			log.Printf("拉取任务消息异常: %v", err)
			continue
		}

		var task models.ScanTask
		if err := json.Unmarshal(m.Value, &task); err != nil {
			log.Printf("无效格式: %v", err)
			continue
		}

		taskChan <- task
	}
}
