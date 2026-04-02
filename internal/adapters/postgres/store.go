package postgres

import (
	"context"
	"database/sql"
	"strings"
	"time"

	"github.com/jmoiron/sqlx"

	"chain-index/internal/domain"
)

type Store struct {
	db *sqlx.DB
}

func NewStore(db *sqlx.DB) *Store {
	return &Store{db: db}
}

func (s *Store) Ping(ctx context.Context) error {
	return s.db.PingContext(ctx)
}

func (s *Store) UpsertBlocks(ctx context.Context, blocks []domain.Block) error {
	if len(blocks) == 0 {
		return nil
	}
	tx, err := s.db.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	query := s.db.Rebind(`
INSERT INTO indexed_blocks (
block_number, block_hash, parent_hash, block_timestamp, created_at, updated_at
) VALUES (?, ?, ?, ?, ?, ?)
ON CONFLICT(block_number) DO UPDATE SET
block_hash = excluded.block_hash,
parent_hash = excluded.parent_hash,
block_timestamp = excluded.block_timestamp,
updated_at = excluded.updated_at
`)
	for _, block := range blocks {
		now := nowString()
		if _, err := tx.ExecContext(ctx, query,
			block.Number,
			normalizeHex(block.Hash),
			normalizeHex(block.ParentHash),
			timePtrString(block.Timestamp),
			now,
			now,
		); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) UpsertTransfers(ctx context.Context, transfers []domain.Transfer) error {
	if len(transfers) == 0 {
		return nil
	}
	tx, err := s.db.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	query := s.db.Rebind(`
INSERT INTO transfers (
block_number, block_hash, tx_hash, log_index, from_address, to_address, value, token_address, block_timestamp, created_at, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(block_number, log_index) DO UPDATE SET
block_hash = excluded.block_hash,
tx_hash = excluded.tx_hash,
from_address = excluded.from_address,
to_address = excluded.to_address,
value = excluded.value,
token_address = excluded.token_address,
block_timestamp = excluded.block_timestamp,
updated_at = excluded.updated_at
`)
	for _, transfer := range transfers {
		now := nowString()
		if _, err := tx.ExecContext(ctx, query,
			transfer.BlockNumber,
			normalizeHex(transfer.BlockHash),
			normalizeHex(transfer.TxHash),
			transfer.LogIndex,
			normalizeHex(transfer.FromAddress),
			normalizeHex(transfer.ToAddress),
			transfer.Value,
			normalizeHex(transfer.TokenAddress),
			timePtrString(transfer.Timestamp),
			now,
			now,
		); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) BlockHash(ctx context.Context, number uint64) (string, bool, error) {
	var hash string
	err := s.db.GetContext(ctx, &hash, s.db.Rebind(`SELECT block_hash FROM indexed_blocks WHERE block_number = ?`), number)
	if err == sql.ErrNoRows {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return hash, true, nil
}

func (s *Store) LatestBlock(ctx context.Context) (*domain.Block, error) {
	var row struct {
		Number       uint64         `db:"block_number"`
		Hash         string         `db:"block_hash"`
		ParentHash   string         `db:"parent_hash"`
		BlockTimeRaw sql.NullString `db:"block_timestamp"`
	}
	err := s.db.GetContext(ctx, &row, s.db.Rebind(`
SELECT block_number, block_hash, parent_hash, block_timestamp
FROM indexed_blocks
ORDER BY block_number DESC
LIMIT 1
`))
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	block := &domain.Block{Number: row.Number, Hash: row.Hash, ParentHash: row.ParentHash}
	if row.BlockTimeRaw.Valid {
		if ts, err := parseTime(row.BlockTimeRaw.String); err == nil {
			block.Timestamp = &ts
		}
	}
	return block, nil
}

func (s *Store) DeleteFromBlock(ctx context.Context, number uint64) error {
	tx, err := s.db.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, s.db.Rebind(`DELETE FROM transfers WHERE block_number >= ?`), number); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, s.db.Rebind(`DELETE FROM indexed_blocks WHERE block_number >= ?`), number); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) ListTransfers(ctx context.Context, filter domain.TransferFilter) ([]domain.Transfer, error) {
	query := strings.Builder{}
	query.WriteString(`SELECT block_number, block_hash, tx_hash, log_index, from_address, to_address, value, token_address, block_timestamp, created_at, updated_at FROM transfers WHERE 1=1`)
	args := make([]any, 0, 4)
	if filter.Address != "" {
		query.WriteString(` AND (from_address = ? OR to_address = ?)`)
		args = append(args, normalizeHex(filter.Address), normalizeHex(filter.Address))
	}
	if filter.Token != "" {
		query.WriteString(` AND token_address = ?`)
		args = append(args, normalizeHex(filter.Token))
	}
	query.WriteString(` ORDER BY block_number DESC, log_index DESC`)
	if filter.Limit <= 0 {
		filter.Limit = 100
	}
	query.WriteString(` LIMIT ?`)
	args = append(args, filter.Limit)
	query.WriteString(` OFFSET ?`)
	args = append(args, filter.Offset)

	rows, err := s.db.QueryContext(ctx, s.db.Rebind(query.String()), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []domain.Transfer
	for rows.Next() {
		transfer, err := scanTransfer(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, transfer)
	}
	return out, rows.Err()
}

func (s *Store) Stats(ctx context.Context) (domain.Stats, error) {
	var stats domain.Stats
	var latestBlockTimestamp sql.NullString
	err := s.db.QueryRowContext(ctx, s.db.Rebind(`
SELECT
(SELECT COUNT(*) FROM transfers) AS transfer_count,
(SELECT COUNT(*) FROM indexed_blocks) AS block_count,
COALESCE(MAX(block_number), 0) AS latest_block,
MAX(block_timestamp) AS latest_block_timestamp
FROM indexed_blocks
`)).Scan(&stats.TransferCount, &stats.BlockCount, &stats.LatestBlock, &latestBlockTimestamp)
	if err != nil {
		return domain.Stats{}, err
	}
	if latestBlockTimestamp.Valid {
		if ts, err := parseTime(latestBlockTimestamp.String); err == nil {
			stats.LatestBlockTimestamp = &ts
		}
	}
	return stats, nil
}

func scanTransfer(rows *sql.Rows) (domain.Transfer, error) {
	var transfer domain.Transfer
	var timestamp sql.NullString
	var createdAt string
	var updatedAt string
	if err := rows.Scan(
		&transfer.BlockNumber,
		&transfer.BlockHash,
		&transfer.TxHash,
		&transfer.LogIndex,
		&transfer.FromAddress,
		&transfer.ToAddress,
		&transfer.Value,
		&transfer.TokenAddress,
		&timestamp,
		&createdAt,
		&updatedAt,
	); err != nil {
		return domain.Transfer{}, err
	}
	if timestamp.Valid {
		if ts, err := parseTime(timestamp.String); err == nil {
			transfer.Timestamp = &ts
		}
	}
	if ts, err := parseTime(createdAt); err == nil {
		transfer.CreatedAt = ts
	}
	if ts, err := parseTime(updatedAt); err == nil {
		transfer.UpdatedAt = ts
	}
	return transfer, nil
}

func normalizeHex(value string) string {
	return strings.ToLower(strings.TrimSpace(value))
}

func nowString() string {
	return time.Now().UTC().Format(time.RFC3339Nano)
}

func timePtrString(ts *time.Time) any {
	if ts == nil || ts.IsZero() {
		return nil
	}
	return ts.UTC().Format(time.RFC3339Nano)
}

func parseTime(value string) (time.Time, error) {
	layouts := []string{time.RFC3339Nano, time.RFC3339, "2006-01-02 15:04:05"}
	var lastErr error
	for _, layout := range layouts {
		parsed, err := time.Parse(layout, value)
		if err == nil {
			return parsed.UTC(), nil
		}
		lastErr = err
	}
	return time.Time{}, lastErr
}
