package kafka

import (
	"context"
	"testing"

	"chain-index/internal/domain"
)

func TestPublishTransferAndCloseNilWriter(t *testing.T) {
	b := &Broker{}
	if err := b.PublishTransfer(context.Background(), domain.Transfer{TxHash: "0x1"}); err == nil {
		t.Fatal("expected error for nil writer")
	}
	if err := b.Close(); err != nil {
		t.Fatalf("expected nil close error, got %v", err)
	}
}

func TestNewCreatesBroker(t *testing.T) {
	b := New([]string{"localhost:9092"}, "topic")
	if b == nil {
		t.Fatal("expected broker")
	}
}
