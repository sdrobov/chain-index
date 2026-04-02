package postgres

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jmoiron/sqlx"
	_ "modernc.org/sqlite"

	"chain-index/internal/domain"
)

func TestUpsertTransfersIsIdempotent(t *testing.T) {
	ctx := context.Background()
	db, err := sqlx.Open("sqlite", "file:transfers-upsert?mode=memory&cache=shared")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)

	store := NewStore(db)
	if err := Migrate(ctx, db, nil); err != nil {
		t.Fatal(err)
	}

	ts := time.Date(2024, 1, 1, 12, 0, 0, 0, time.UTC)
	transfer := domain.Transfer{
		BlockNumber:  123,
		BlockHash:    "0xabc",
		TxHash:       "0xdef",
		LogIndex:     5,
		FromAddress:  "0x111",
		ToAddress:    "0x222",
		Value:        "100",
		TokenAddress: "0x333",
		Timestamp:    &ts,
	}

	if err := store.UpsertTransfers(ctx, []domain.Transfer{transfer}); err != nil {
		t.Fatal(err)
	}

	transfer.Value = "200"
	if err := store.UpsertTransfers(ctx, []domain.Transfer{transfer}); err != nil {
		t.Fatal(err)
	}

	var count int
	var value string
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*), value FROM transfers WHERE block_number = ? AND log_index = ?`, 123, 5).Scan(&count, &value); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("expected 1 row, got %d", count)
	}
	if value != "200" {
		t.Fatalf("expected updated value, got %s", value)
	}
}

func TestLatestBlockAndDeleteFromBlock(t *testing.T) {
	ctx := context.Background()
	db, err := sqlx.Open("sqlite", "file:blocks?mode=memory&cache=shared")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)

	store := NewStore(db)
	if err := Migrate(ctx, db, nil); err != nil {
		t.Fatal(err)
	}

	ts := time.Date(2024, 1, 1, 12, 0, 0, 0, time.UTC)
	if err := store.UpsertBlocks(ctx, []domain.Block{{Number: 1, Hash: "0xaaa", ParentHash: "0x000", Timestamp: &ts}, {Number: 2, Hash: "0xbbb", ParentHash: "0xaaa", Timestamp: &ts}}); err != nil {
		t.Fatal(err)
	}

	latest, err := store.LatestBlock(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if latest == nil || latest.Number != 2 {
		t.Fatalf("expected latest block 2, got %#v", latest)
	}

	if err := store.DeleteFromBlock(ctx, 2); err != nil {
		t.Fatal(err)
	}

	var count int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM indexed_blocks`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("expected 1 block after deletion, got %d", count)
	}
}

func testStore(t *testing.T) (*Store, context.Context) {
	t.Helper()

	dsn := fmt.Sprintf("file:%s?mode=memory&cache=shared", strings.NewReplacer("/", "_", " ", "_").Replace(t.Name()))
	db, err := sqlx.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })

	ctx := context.Background()
	if err := Migrate(ctx, db, nil); err != nil {
		t.Fatal(err)
	}

	return NewStore(db), ctx
}

func TestStorePingAndEmptyPaths(t *testing.T) {
	store, ctx := testStore(t)

	if err := store.Ping(ctx); err != nil {
		t.Fatalf("ping: %v", err)
	}
	if err := store.UpsertBlocks(ctx, nil); err != nil {
		t.Fatalf("empty block upsert: %v", err)
	}
	if err := store.UpsertTransfers(ctx, nil); err != nil {
		t.Fatalf("empty transfer upsert: %v", err)
	}

	hash, ok, err := store.BlockHash(ctx, 1)
	if err != nil {
		t.Fatalf("block hash: %v", err)
	}
	if ok || hash != "" {
		t.Fatalf("expected missing block hash, got %q ok=%v", hash, ok)
	}

	latest, err := store.LatestBlock(ctx)
	if err != nil {
		t.Fatalf("latest block: %v", err)
	}
	if latest != nil {
		t.Fatalf("expected no latest block, got %#v", latest)
	}
}

func TestListTransfersFilteringAndOrdering(t *testing.T) {
	store, ctx := testStore(t)

	ts := time.Date(2024, 1, 2, 3, 4, 5, 123456789, time.FixedZone("UTC+2", 2*60*60))
	if err := store.UpsertTransfers(ctx, []domain.Transfer{
		{
			BlockNumber:  2,
			BlockHash:    "0xB2",
			TxHash:       "0xT2",
			LogIndex:     1,
			FromAddress:  "0xAAA",
			ToAddress:    "0xBBB",
			Value:        "10",
			TokenAddress: "0xABC",
			Timestamp:    &ts,
		},
		{
			BlockNumber:  3,
			BlockHash:    "0xB3",
			TxHash:       "0xT3",
			LogIndex:     2,
			FromAddress:  "0xCCC",
			ToAddress:    "0xDDD",
			Value:        "20",
			TokenAddress: "0xABC",
			Timestamp:    &ts,
		},
		{
			BlockNumber:  3,
			BlockHash:    "0xB3",
			TxHash:       "0xT4",
			LogIndex:     1,
			FromAddress:  "0xAAA",
			ToAddress:    "0xEEE",
			Value:        "30",
			TokenAddress: "0xDEF",
		},
	}); err != nil {
		t.Fatal(err)
	}

	t.Run("token filter", func(t *testing.T) {
		got, err := store.ListTransfers(ctx, domain.TransferFilter{Token: "0xABC", Limit: 0})
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 2 {
			t.Fatalf("expected 2 transfers, got %d", len(got))
		}
		if got[0].BlockNumber != 3 || got[0].LogIndex != 2 || got[1].BlockNumber != 2 || got[1].LogIndex != 1 {
			t.Fatalf("unexpected ordering: %#v", got)
		}
		if got[0].TokenAddress != "0xabc" || got[1].TokenAddress != "0xabc" {
			t.Fatalf("expected normalized token filter results, got %#v", got)
		}
	})

	t.Run("address filter", func(t *testing.T) {
		got, err := store.ListTransfers(ctx, domain.TransferFilter{Address: "0xAAA", Limit: 10})
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 2 {
			t.Fatalf("expected 2 transfers, got %d", len(got))
		}
		if got[0].BlockNumber != 3 || got[0].LogIndex != 1 || got[1].BlockNumber != 2 || got[1].LogIndex != 1 {
			t.Fatalf("unexpected ordering: %#v", got)
		}
	})

	t.Run("default limit and timestamps", func(t *testing.T) {
		got, err := store.ListTransfers(ctx, domain.TransferFilter{})
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 3 {
			t.Fatalf("expected 3 transfers, got %d", len(got))
		}
		if got[0].BlockNumber != 3 || got[0].LogIndex != 2 || got[1].BlockNumber != 3 || got[1].LogIndex != 1 || got[2].BlockNumber != 2 || got[2].LogIndex != 1 {
			t.Fatalf("unexpected ordering: %#v", got)
		}
		if got[1].Timestamp != nil {
			t.Fatalf("expected nil timestamp for row 2, got %#v", got[1].Timestamp)
		}
		if got[0].CreatedAt.IsZero() || got[0].UpdatedAt.IsZero() {
			t.Fatalf("expected parsed created/updated timestamps, got %#v", got[0])
		}
	})
}

func TestStatsAndTimeHelpers(t *testing.T) {
	store, ctx := testStore(t)

	older := time.Date(2024, 1, 1, 10, 0, 0, 0, time.UTC)
	newer := time.Date(2024, 1, 2, 11, 30, 0, 0, time.UTC)
	if err := store.UpsertBlocks(ctx, []domain.Block{
		{Number: 1, Hash: "0xA", ParentHash: "0x0", Timestamp: &older},
		{Number: 2, Hash: "0xB", ParentHash: "0xA", Timestamp: &newer},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertTransfers(ctx, []domain.Transfer{
		{BlockNumber: 2, BlockHash: "0xB", TxHash: "0x1", LogIndex: 1, FromAddress: "0x1", ToAddress: "0x2", Value: "42", TokenAddress: "0x3", Timestamp: &newer},
	}); err != nil {
		t.Fatal(err)
	}

	stats, err := store.Stats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if stats.TransferCount != 1 || stats.BlockCount != 2 || stats.LatestBlock != 2 {
		t.Fatalf("unexpected stats: %#v", stats)
	}
	if stats.LatestBlockTimestamp == nil || !stats.LatestBlockTimestamp.Equal(newer) {
		t.Fatalf("expected latest timestamp %v, got %#v", newer, stats.LatestBlockTimestamp)
	}

	t.Run("parseTime layouts", func(t *testing.T) {
		cases := []struct {
			name  string
			value string
			want  time.Time
		}{
			{name: "rfc3339nano", value: "2024-01-02T03:04:05.123456789Z", want: time.Date(2024, 1, 2, 3, 4, 5, 123456789, time.UTC)},
			{name: "rfc3339", value: "2024-01-02T03:04:05Z", want: time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)},
			{name: "legacy", value: "2024-01-02 03:04:05", want: time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				got, err := parseTime(tc.value)
				if err != nil {
					t.Fatal(err)
				}
				if !got.Equal(tc.want) {
					t.Fatalf("expected %v, got %v", tc.want, got)
				}
			})
		}
		if _, err := parseTime("not-a-time"); err == nil {
			t.Fatal("expected parse failure")
		}
	})

	t.Run("timePtrString", func(t *testing.T) {
		if got := timePtrString(nil); got != nil {
			t.Fatalf("expected nil, got %#v", got)
		}
		var zero time.Time
		if got := timePtrString(&zero); got != nil {
			t.Fatalf("expected nil for zero time, got %#v", got)
		}
		zoned := time.Date(2024, 1, 2, 3, 4, 5, 123456789, time.FixedZone("offset", 2*60*60))
		want := zoned.UTC().Format(time.RFC3339Nano)
		if got := timePtrString(&zoned); got != want {
			t.Fatalf("expected %q, got %#v", want, got)
		}
	})
}
