package query

import (
	"context"
	"testing"

	"chain-index/internal/domain"
	portsmocks "chain-index/internal/ports/mocks"
	"github.com/stretchr/testify/mock"
)

func TestListTransfers(t *testing.T) {
	store := portsmocks.NewStore(t)
	svc := New(store)
	ctx := context.Background()
	filter := domain.TransferFilter{Address: "0xabc", Token: "0xdef", Limit: 25, Offset: 10}
	transfers := []domain.Transfer{{TxHash: "0x1"}, {TxHash: "0x2"}}

	store.EXPECT().ListTransfers(ctx, filter).Return(transfers, nil)

	got, err := svc.ListTransfers(ctx, filter)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(transfers) || got[0].TxHash != "0x1" || got[1].TxHash != "0x2" {
		t.Fatalf("unexpected transfers: %#v", got)
	}
}

func TestStats(t *testing.T) {
	store := portsmocks.NewStore(t)
	svc := New(store)
	ctx := context.Background()
	want := domain.Stats{TransferCount: 9, BlockCount: 4, LatestBlock: 123}

	store.EXPECT().Stats(mock.Anything).Return(want, nil)

	got, err := svc.Stats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("unexpected stats: %#v", got)
	}
}
