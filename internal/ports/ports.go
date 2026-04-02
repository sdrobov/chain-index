package ports

import (
	"context"

	"chain-index/internal/domain"
)

type Store interface {
	Ping(ctx context.Context) error
	UpsertBlocks(ctx context.Context, blocks []domain.Block) error
	UpsertTransfers(ctx context.Context, transfers []domain.Transfer) error
	BlockHash(ctx context.Context, number uint64) (string, bool, error)
	LatestBlock(ctx context.Context) (*domain.Block, error)
	DeleteFromBlock(ctx context.Context, number uint64) error
	ListTransfers(ctx context.Context, filter domain.TransferFilter) ([]domain.Transfer, error)
	Stats(ctx context.Context) (domain.Stats, error)
}

type ChainReader interface {
	LatestFinalizedBlock(ctx context.Context) (uint64, error)
	FetchHeaders(ctx context.Context, numbers []uint64) (map[uint64]domain.Block, error)
	FetchTransferLogs(ctx context.Context, from, to uint64, tokenAddresses []string) ([]domain.Transfer, error)
}

type Broker interface {
	PublishTransfer(ctx context.Context, transfer domain.Transfer) error
	Close() error
}
