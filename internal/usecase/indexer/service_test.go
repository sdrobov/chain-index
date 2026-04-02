package indexer

import (
	"context"
	"errors"
	"log"
	"testing"
	"time"

	"chain-index/internal/config"
	"chain-index/internal/domain"
	"chain-index/internal/observability"
	portsmocks "chain-index/internal/ports/mocks"
	"github.com/stretchr/testify/mock"
)

func TestProcessBatchDetectsReorg(t *testing.T) {
	store := portsmocks.NewStore(t)
	chain := portsmocks.NewChainReader(t)
	broker := portsmocks.NewBroker(t)
	svc := New(store, chain, broker, config.Config{BatchSize: 100}, observability.NewMetrics(), log.Default())

	prev := block(9, "0xaaa", "0x000", time.Unix(10, 0))
	chainHeaders := map[uint64]domain.Block{
		9:  block(9, "0xbbb", "0x000", time.Unix(10, 0)),
		10: block(10, "0xccc", "0xbbb", time.Unix(20, 0)),
		11: block(11, "0xddd", "0xccc", time.Unix(30, 0)),
		12: block(12, "0xeee", "0xddd", time.Unix(40, 0)),
	}

	store.EXPECT().BlockHash(mock.Anything, uint64(9)).Return(prev.Hash, true, nil)
	store.EXPECT().DeleteFromBlock(mock.Anything, uint64(9)).Return(nil)
	chain.EXPECT().FetchHeaders(mock.Anything, []uint64{9, 10, 11, 12}).Return(chainHeaders, nil)

	next, reorg, err := svc.processBatch(context.Background(), 10, 12, 12)
	if err != nil {
		t.Fatal(err)
	}
	if !reorg {
		t.Fatal("expected reorg detection")
	}
	if next != 9 {
		t.Fatalf("expected rewind to 9, got %d", next)
	}
}

func TestStartCursor(t *testing.T) {
	t.Run("uses latest block plus one", func(t *testing.T) {
		store := portsmocks.NewStore(t)
		chain := portsmocks.NewChainReader(t)
		broker := portsmocks.NewBroker(t)
		svc := New(store, chain, broker, config.Config{StartBlock: 5}, observability.NewMetrics(), log.Default())

		latest := &domain.Block{Number: 11}
		store.EXPECT().LatestBlock(mock.Anything).Return(latest, nil)

		got, err := svc.startCursor(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if want := uint64(12); got != want {
			t.Fatalf("expected %d, got %d", want, got)
		}
	})

	t.Run("uses configured start block when store is empty", func(t *testing.T) {
		store := portsmocks.NewStore(t)
		chain := portsmocks.NewChainReader(t)
		broker := portsmocks.NewBroker(t)
		svc := New(store, chain, broker, config.Config{StartBlock: 7}, observability.NewMetrics(), log.Default())

		store.EXPECT().LatestBlock(mock.Anything).Return((*domain.Block)(nil), nil)

		got, err := svc.startCursor(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if want := uint64(7); got != want {
			t.Fatalf("expected %d, got %d", want, got)
		}
	})
}

func TestRunOnceHappyPath(t *testing.T) {
	store := portsmocks.NewStore(t)
	chain := portsmocks.NewChainReader(t)
	broker := portsmocks.NewBroker(t)
	svc := New(store, chain, broker, config.Config{
		Mode:                          "backfill",
		StartBlock:                    5,
		BatchSize:                     10,
		TokenAddresses:                []string{"0xaaa"},
		BrokerKind:                    "memory",
		PollInterval:                  time.Second,
		RPCRetries:                    1,
		FinalityFallbackConfirmations: 2,
	}, observability.NewMetrics(), log.Default())

	t4 := ts(40)
	t5 := ts(50)
	t6 := ts(60)
	t7 := ts(70)
	headers := map[uint64]domain.Block{
		4: block(4, "0x4", "0x3", t4),
		5: block(5, "0x5", "0x4", t5),
		6: block(6, "0x6", "0x5", t6),
		7: block(7, "0x7", "0x6", t7),
	}
	transfers := []domain.Transfer{
		{BlockNumber: 5, TxHash: "0x1", LogIndex: 0, TokenAddress: "0xaaa"},
		{BlockNumber: 7, TxHash: "0x2", LogIndex: 1, TokenAddress: "0xaaa"},
	}
	expectedTransfers := []domain.Transfer{
		{BlockNumber: 5, TxHash: "0x1", LogIndex: 0, TokenAddress: "0xaaa", Timestamp: &t5},
		{BlockNumber: 7, TxHash: "0x2", LogIndex: 1, TokenAddress: "0xaaa", Timestamp: &t7},
	}

	store.EXPECT().LatestBlock(mock.Anything).Return((*domain.Block)(nil), nil)
	store.EXPECT().BlockHash(mock.Anything, uint64(4)).Return("", false, nil)
	chain.EXPECT().LatestFinalizedBlock(mock.Anything).Return(uint64(7), nil)
	chain.EXPECT().FetchHeaders(mock.Anything, []uint64{4, 5, 6, 7}).Return(headers, nil)
	chain.EXPECT().FetchTransferLogs(mock.Anything, uint64(5), uint64(7), []string{"0xaaa"}).Return(transfers, nil)
	store.EXPECT().UpsertBlocks(mock.Anything, []domain.Block{headers[5], headers[6], headers[7]}).Return(nil)
	store.EXPECT().UpsertTransfers(mock.Anything, expectedTransfers).Return(nil)
	broker.EXPECT().PublishTransfer(mock.Anything, expectedTransfers[0]).Return(nil)
	broker.EXPECT().PublishTransfer(mock.Anything, expectedTransfers[1]).Return(nil)

	if err := svc.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestRunLiveModeStopsOnCancel(t *testing.T) {
	store := portsmocks.NewStore(t)
	chain := portsmocks.NewChainReader(t)
	broker := portsmocks.NewBroker(t)
	svc := New(store, chain, broker, config.Config{
		Mode:           "live",
		StartBlock:     5,
		BatchSize:      10,
		PollInterval:   50 * time.Millisecond,
		TokenAddresses: []string{"0xaaa"},
	}, observability.NewMetrics(), log.Default())

	t4 := ts(40)
	t5 := ts(50)
	t6 := ts(60)
	t7 := ts(70)
	headers := map[uint64]domain.Block{
		4: block(4, "0x4", "0x3", t4),
		5: block(5, "0x5", "0x4", t5),
		6: block(6, "0x6", "0x5", t6),
		7: block(7, "0x7", "0x6", t7),
	}
	transfers := []domain.Transfer{{BlockNumber: 5, TxHash: "0x1", LogIndex: 0, TokenAddress: "0xaaa"}}
	expectedTransfers := []domain.Transfer{{BlockNumber: 5, TxHash: "0x1", LogIndex: 0, TokenAddress: "0xaaa", Timestamp: &t5}}

	store.EXPECT().LatestBlock(mock.Anything).Return((*domain.Block)(nil), nil)
	store.EXPECT().BlockHash(mock.Anything, uint64(4)).Return("", false, nil)
	chain.EXPECT().LatestFinalizedBlock(mock.Anything).Return(uint64(7), nil)
	chain.EXPECT().FetchHeaders(mock.Anything, []uint64{4, 5, 6, 7}).Return(headers, nil)
	chain.EXPECT().FetchTransferLogs(mock.Anything, uint64(5), uint64(7), []string{"0xaaa"}).Return(transfers, nil)
	store.EXPECT().UpsertBlocks(mock.Anything, []domain.Block{headers[5], headers[6], headers[7]}).Return(nil)
	store.EXPECT().UpsertTransfers(mock.Anything, expectedTransfers).Return(nil)
	broker.EXPECT().PublishTransfer(mock.Anything, expectedTransfers[0]).Return(nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	time.AfterFunc(10*time.Millisecond, cancel)

	err := svc.Run(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context canceled, got %v", err)
	}
}

func block(number uint64, hash, parent string, ts time.Time) domain.Block {
	return domain.Block{Number: number, Hash: hash, ParentHash: parent, Timestamp: &ts}
}

func ts(second int64) time.Time {
	return time.Unix(second, 0).UTC()
}
