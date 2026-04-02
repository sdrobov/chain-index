package query

import (
	"context"

	"chain-index/internal/domain"
	"chain-index/internal/ports"
)

type Service struct {
	store ports.Store
}

func New(store ports.Store) *Service {
	return &Service{store: store}
}

func (s *Service) ListTransfers(ctx context.Context, filter domain.TransferFilter) ([]domain.Transfer, error) {
	return s.store.ListTransfers(ctx, filter)
}

func (s *Service) Stats(ctx context.Context) (domain.Stats, error) {
	return s.store.Stats(ctx)
}
