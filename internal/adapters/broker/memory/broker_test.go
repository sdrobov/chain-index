package memory

import (
	"context"
	"errors"
	"testing"

	"chain-index/internal/domain"
)

func TestPublishSnapshotAndClose(t *testing.T) {
	b := New()
	transfer := domain.Transfer{TxHash: "0x1"}
	if err := b.PublishTransfer(context.Background(), transfer); err != nil {
		t.Fatalf("publish: %v", err)
	}
	got := b.Snapshot()
	if len(got) != 1 || got[0].TxHash != "0x1" {
		t.Fatalf("unexpected snapshot: %#v", got)
	}
	got[0].TxHash = "mutated"
	if b.Snapshot()[0].TxHash != "0x1" {
		t.Fatal("snapshot should be a copy")
	}
	if err := b.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}

func TestPublishTransferRespectsContext(t *testing.T) {
	b := New()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := b.PublishTransfer(ctx, domain.Transfer{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context canceled, got %v", err)
	}
}
