-- +goose Up
CREATE TABLE IF NOT EXISTS indexed_blocks (
	block_number BIGINT PRIMARY KEY,
	block_hash TEXT NOT NULL,
	parent_hash TEXT NOT NULL,
	block_timestamp TEXT NULL,
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS indexed_blocks_hash_idx ON indexed_blocks(block_hash);

CREATE TABLE IF NOT EXISTS transfers (
	block_number BIGINT NOT NULL,
	block_hash TEXT NOT NULL,
	tx_hash TEXT NOT NULL,
	log_index BIGINT NOT NULL,
	from_address TEXT NOT NULL,
	to_address TEXT NOT NULL,
	value TEXT NOT NULL,
	token_address TEXT NOT NULL,
	block_timestamp TEXT NULL,
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL,
	PRIMARY KEY (block_number, log_index)
);

CREATE INDEX IF NOT EXISTS transfers_from_address_idx ON transfers(from_address);
CREATE INDEX IF NOT EXISTS transfers_to_address_idx ON transfers(to_address);
CREATE INDEX IF NOT EXISTS transfers_token_address_idx ON transfers(token_address);
CREATE INDEX IF NOT EXISTS transfers_block_number_idx ON transfers(block_number DESC);

-- +goose Down
DROP TABLE IF EXISTS transfers;
DROP TABLE IF EXISTS indexed_blocks;
