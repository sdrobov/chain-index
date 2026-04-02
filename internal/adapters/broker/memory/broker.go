package memory

import (
	"context"
	"sync"

	"chain-index/internal/domain"
)

type Broker struct {
	mu        sync.Mutex
	transfers []domain.Transfer
}

func New() *Broker {
	return &Broker{}
}

func (b *Broker) PublishTransfer(ctx context.Context, transfer domain.Transfer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.transfers = append(b.transfers, transfer)
	return nil
}

func (b *Broker) Close() error {
	return nil
}

func (b *Broker) Snapshot() []domain.Transfer {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]domain.Transfer, len(b.transfers))
	copy(out, b.transfers)
	return out
}
