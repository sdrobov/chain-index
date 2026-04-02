package kafka

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/segmentio/kafka-go"

	"chain-index/internal/domain"
)

type Broker struct {
	writer *kafka.Writer
}

func New(brokers []string, topic string) *Broker {
	return &Broker{
		writer: kafka.NewWriter(kafka.WriterConfig{
			Brokers:  brokers,
			Topic:    topic,
			Balancer: &kafka.LeastBytes{},
		}),
	}
}

func (b *Broker) PublishTransfer(ctx context.Context, transfer domain.Transfer) error {
	if b == nil || b.writer == nil {
		return fmt.Errorf("kafka broker not configured")
	}
	payload, err := json.Marshal(transfer)
	if err != nil {
		return err
	}
	return b.writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(transfer.TxHash),
		Value: payload,
	})
}

func (b *Broker) Close() error {
	if b == nil || b.writer == nil {
		return nil
	}
	return b.writer.Close()
}
