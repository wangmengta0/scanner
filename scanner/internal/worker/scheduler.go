package worker

import (
	"context"
	"log"
	"time"

	"scanner/internal/cache"
	"scanner/internal/models"
	"scanner/internal/mq"
	"scanner/internal/scanner"
)

type ScanWorker struct {
	cache    *cache.ProgressCache
	producer *mq.ResultProducer
	scanner  *scanner.MasscanRunner
	taskChan <-chan models.ScanTask
}

func NewScanWorker(c *cache.ProgressCache, p *mq.ResultProducer, s *scanner.MasscanRunner, tc <-chan models.ScanTask) *ScanWorker {
	return &ScanWorker{
		cache:    c,
		producer: p,
		scanner:  s,
		taskChan: tc,
	}
}

func (w *ScanWorker) Start(concurrency int) {
	for i := 0; i < concurrency; i++ {
		go func(workerID int) {
			for task := range w.taskChan {
				log.Printf("[Worker %d] 正在执行任务 %s, 目标: %s", workerID, task.TaskID, task.Target)
				w.execute(task)
				log.Printf("[Worker %d] 任务执行完毕 %s", workerID, task.TaskID)
			}
		}(i)
	}
}

func (w *ScanWorker) execute(task models.ScanTask) {
	w.cache.SetProgress(task.TaskID, "Started")

	onResult := func(ip, port string) {
		res := models.ScanResult{
			TaskID:    task.TaskID,
			IP:        ip,
			Port:      port,
			Timestamp: time.Now().Unix(),
		}
		_ = w.producer.SendResult(res)
		log.Printf("[结果发现] 任务 %s -> 发现主机 %s 开放端口: %s", task.TaskID, ip, port)
	}

	onProgress := func(percent string) {
		w.cache.SetProgress(task.TaskID, percent)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	err := w.scanner.Run(ctx, task, onResult, onProgress)
	if err != nil {
		log.Printf("任务 %s 执行失败: %v", task.TaskID, err)
		w.cache.SetProgress(task.TaskID, "Failed")
	} else {
		w.cache.SetProgress(task.TaskID, "100% (Finished)")
	}
}
