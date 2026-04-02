package indexer

import (
	"context"
	"fmt"
	"log"
	"sort"
	"strings"
	"time"

	"chain-index/internal/config"
	"chain-index/internal/domain"
	"chain-index/internal/observability"
	"chain-index/internal/ports"
)

type Service struct {
	store   ports.Store
	chain   ports.ChainReader
	broker  ports.Broker
	cfg     config.Config
	metrics *observability.Metrics
	logger  *log.Logger
}

func New(store ports.Store, chain ports.ChainReader, broker ports.Broker, cfg config.Config, metrics *observability.Metrics, logger *log.Logger) *Service {
	if logger == nil {
		logger = log.Default()
	}
	return &Service{store: store, chain: chain, broker: broker, cfg: cfg, metrics: metrics, logger: logger}
}

func (s *Service) Run(ctx context.Context) error {
	if s.cfg.Mode == "live" {
		ticker := time.NewTicker(s.cfg.PollInterval)
		defer ticker.Stop()
		for {
			if err := s.RunOnce(ctx); err != nil {
				return err
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-ticker.C:
			}
		}
	}
	return s.RunOnce(ctx)
}

func (s *Service) RunOnce(ctx context.Context) error {
	finalized, err := s.chain.LatestFinalizedBlock(ctx)
	if err != nil {
		return err
	}
	start, err := s.startCursor(ctx)
	if err != nil {
		return err
	}
	limit := finalized
	if s.cfg.EndBlock != nil && *s.cfg.EndBlock < limit {
		limit = *s.cfg.EndBlock
	}
	if start > limit {
		s.updateLag(limit, limit, nil)
		return nil
	}

	cursor := start
	for cursor <= limit {
		end := cursor + uint64(s.cfg.BatchSize) - 1
		if end < cursor || end > limit {
			end = limit
		}
		next, reorg, err := s.processBatch(ctx, cursor, end, finalized)
		if err != nil {
			return err
		}
		cursor = next
		if reorg {
			continue
		}
	}
	return nil
}

func (s *Service) startCursor(ctx context.Context) (uint64, error) {
	start := s.cfg.StartBlock
	latest, err := s.store.LatestBlock(ctx)
	if err != nil {
		return 0, err
	}
	if latest != nil && latest.Number+1 > start {
		start = latest.Number + 1
	}
	return start, nil
}

func (s *Service) processBatch(ctx context.Context, start, end, latestFinalized uint64) (uint64, bool, error) {
	numbers := make([]uint64, 0, end-start+1+boolToUint64(start > 0))
	if start > 0 {
		numbers = append(numbers, start-1)
	}
	for i := start; i <= end; i++ {
		numbers = append(numbers, i)
	}

	headers, err := s.chain.FetchHeaders(ctx, numbers)
	if err != nil {
		return 0, false, err
	}
	ordered := sortedKeys(headers)
	if len(ordered) == 0 {
		return end + 1, false, nil
	}

	if start > 0 {
		observedPrev, ok := headers[start-1]
		if !ok {
			return 0, false, fmt.Errorf("missing previous block header for %d", start-1)
		}
		storedPrevHash, found, err := s.store.BlockHash(ctx, start-1)
		if err != nil {
			return 0, false, err
		}
		if found && !sameHash(storedPrevHash, observedPrev.Hash) {
			if err := s.store.DeleteFromBlock(ctx, start-1); err != nil {
				return 0, false, err
			}
			s.updateLag(latestFinalized, start-1, observedPrev.Timestamp)
			return start - 1, true, nil
		}
	}

	for i := 1; i < len(ordered); i++ {
		prev := headers[ordered[i-1]]
		curr := headers[ordered[i]]
		if !sameHash(curr.ParentHash, prev.Hash) {
			if err := s.store.DeleteFromBlock(ctx, curr.Number); err != nil {
				return 0, false, err
			}
			s.updateLag(latestFinalized, curr.Number-1, prev.Timestamp)
			return curr.Number, true, nil
		}
	}

	logs, err := s.chain.FetchTransferLogs(ctx, start, end, s.cfg.TokenAddresses)
	if err != nil {
		return 0, false, err
	}

	blocks := make([]domain.Block, 0, end-start+1)
	for i := start; i <= end; i++ {
		block, ok := headers[i]
		if !ok {
			return 0, false, fmt.Errorf("missing header for block %d", i)
		}
		blocks = append(blocks, block)
	}

	for i := range logs {
		if block, ok := headers[logs[i].BlockNumber]; ok {
			logs[i].Timestamp = block.Timestamp
		}
	}

	if err := s.store.UpsertBlocks(ctx, blocks); err != nil {
		return 0, false, err
	}
	if err := s.store.UpsertTransfers(ctx, logs); err != nil {
		return 0, false, err
	}
	for _, transfer := range logs {
		if s.broker == nil {
			continue
		}
		if err := s.broker.PublishTransfer(ctx, transfer); err != nil {
			s.logger.Printf("broker publish failed: %v", err)
		}
	}

	latestBlock := headers[end]
	s.updateLag(latestFinalized, end, latestBlock.Timestamp)
	return end + 1, false, nil
}

func (s *Service) updateLag(finalized, indexed uint64, timestamp *time.Time) {
	if s.metrics == nil {
		return
	}
	var lagBlocks uint64
	if finalized > indexed {
		lagBlocks = finalized - indexed
	}
	var lagSeconds float64
	if timestamp != nil {
		lagSeconds = time.Since(*timestamp).Seconds()
		if lagSeconds < 0 {
			lagSeconds = 0
		}
	}
	s.metrics.SetLag(lagBlocks, lagSeconds)
}

func boolToUint64(v bool) uint64 {
	if v {
		return 1
	}
	return 0
}

func sortedKeys(m map[uint64]domain.Block) []uint64 {
	keys := make([]uint64, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	return keys
}

func sameHash(a, b string) bool {
	return strings.EqualFold(strings.TrimSpace(a), strings.TrimSpace(b))
}
