package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"scanner/internal/config"
	"scanner/internal/models"
   
	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
)

// readInput 辅助函数，用于读取用户输入并提供默认值
func readInput(reader *bufio.Reader, prompt string, defaultValue string) string {
	fmt.Printf("%s (默认: %s): ", prompt, defaultValue)
	input, _ := reader.ReadString('\n')
	input = strings.TrimSpace(input)
	if input == "" {
		return defaultValue
	}
	return input
}

func main() {
	configFile := "configs/config.yaml"

	// 1. 加载默认配置
	cfg, err := config.LoadConfig(configFile)
	if err != nil {
		log.Fatalf("无法加载配置文件 %s: %v", configFile, err)
	}

	// 2. 初始化 Kafka 投递员 (放在循环外，保持长连接提高性能)
	writer := &kafka.Writer{
		Addr:     kafka.TCP(cfg.Kafka.Brokers),
		Topic:    cfg.Kafka.TopicTasks,
		Balancer: &kafka.RoundRobin{}, // 强制使用轮询策略
	}
	defer writer.Close()

	reader := bufio.NewReader(os.Stdin)

	fmt.Println("=====================================================")
	fmt.Println("🚀 欢迎使用分布式扫描器交互控制台 (输入 'q' 退出)")
	fmt.Println("=====================================================")

	// 3. 进入交互循环
	for {
		fmt.Println("\n--- 开始配置新的一批任务 ---")

		// 读取 Target
		fmt.Print("🎯 目标 IP 或网段 (输入 'q' 退出, 默认: " + cfg.Task.Target + "): ")
		targetInput, _ := reader.ReadString('\n')
		targetInput = strings.TrimSpace(targetInput)
		if targetInput == "q" || targetInput == "quit" {
			fmt.Println("👋 退出控制台，再见！")
			break
		}
		target := cfg.Task.Target
		if targetInput != "" {
			target = targetInput
		}

		// 读取 Ports
		ports := readInput(reader, "🔌 要扫描的端口 (例如 80,443)", cfg.Task.Ports)

		// 读取 Rate
		rateStr := readInput(reader, "⚡ 扫描发包速率", strconv.Itoa(cfg.Task.Rate))
		rate, err := strconv.Atoi(rateStr)
		if err != nil || rate <= 0 {
			fmt.Println("⚠️ 速率输入无效，将使用默认值:", cfg.Task.Rate)
			rate = cfg.Task.Rate
		}

		// 读取 Count (用于测试分发，模拟下发多个相同配置但不同 ID 的任务)
		countStr := readInput(reader, "📦 本批次下发任务数量", "1")
		count, err := strconv.Atoi(countStr)
		if err != nil || count <= 0 {
			fmt.Println("⚠️ 数量输入无效，将使用默认值: 1")
			count = 1
		}

		// 可选：将本次输入作为下一次的默认值体验更好
		cfg.Task.Target = target
		cfg.Task.Ports = ports
		cfg.Task.Rate = rate

		fmt.Printf("\n⚙️  配置确认 -> 目标: %s | 端口: %s | 速率: %d | 批量下发数: %d\n", target, ports, rate, count)
		confirm := readInput(reader, "❓ 确认下发这批任务吗？(y/n)", "y")
		if strings.ToLower(confirm) != "y" {
			fmt.Println("❌ 已取消下发本批次任务。")
			continue
		}

		// ==========================================
		// 4. 执行任务下发逻辑
		// ==========================================
		fmt.Printf("==== 🚀 正在投递 %d 个任务 ====\n", count)
		successCount := 0

		for i := 1; i <= count; i++ {
			task := models.ScanTask{
				TaskID: uuid.New().String(),
				Target: target,
				Ports:  ports,
				Rate:   rate,
			}

			// (可选测试逻辑) 如果批量下发，稍微改变一下网段，方便在 Server 看轮询效果
			if count > 1 && strings.Contains(target, "192.168.") {
				task.Target = fmt.Sprintf("192.168.%d.0/24", i)
			}

			taskBytes, err := json.Marshal(task)
			if err != nil {
				log.Printf("⚠️ 任务 %d 序列化失败: %v\n", i, err)
				continue
			}

			err = writer.WriteMessages(context.Background(),
				kafka.Message{
					Value: taskBytes,
				},
			)
			if err != nil {
				log.Printf("❌ 投递任务 %d 到 Kafka 失败: %v\n", i, err)
				continue
			}

			fmt.Printf("✅ 任务 %d (TaskID: %s...) 已投递 -> Target: %s\n", i, task.TaskID[:8], task.Target)
			successCount++
			time.Sleep(50 * time.Millisecond) // 短暂休眠避免控制台打印错乱
		}
		fmt.Printf("🎉 本批次完成，成功下发 %d 个任务！\n", successCount)
	}
}
