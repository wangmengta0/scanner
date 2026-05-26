package mq

import (
	"context"
	"encoding/json"

	"scanner/internal/models"

	"github.com/segmentio/kafka-go"
)

type ResultProducer struct {
	writer *kafka.Writer
}

func NewResultProducer(broker, topic string) *ResultProducer {
	return &ResultProducer{
		writer: &kafka.Writer{
			Addr:  kafka.TCP(broker),
			Topic: topic,
		},
	}
}

func (r *ResultProducer) SendResult(result models.ScanResult) error {
	data, err := json.Marshal(result)
	if err != nil {
		return err
	}
	return r.writer.WriteMessages(context.Background(), kafka.Message{
		Key:   []byte(result.TaskID),
		Value: data,
	})
}

func (r *ResultProducer) Close() {
	r.writer.Close()
}
