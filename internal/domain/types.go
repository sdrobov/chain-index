package domain

import "time"

type Transfer struct {
	BlockNumber  uint64     `json:"block_number"`
	BlockHash    string     `json:"block_hash"`
	TxHash       string     `json:"tx_hash"`
	LogIndex     uint64     `json:"log_index"`
	FromAddress  string     `json:"from_address"`
	ToAddress    string     `json:"to_address"`
	Value        string     `json:"value"`
	TokenAddress string     `json:"token_address"`
	Timestamp    *time.Time `json:"timestamp,omitempty"`
	CreatedAt    time.Time  `json:"created_at"`
	UpdatedAt    time.Time  `json:"updated_at"`
}

type Block struct {
	Number     uint64     `json:"block_number"`
	Hash       string     `json:"block_hash"`
	ParentHash string     `json:"parent_hash"`
	Timestamp  *time.Time `json:"timestamp,omitempty"`
}

type TransferFilter struct {
	Address string
	Token   string
	Limit   int
	Offset  int
}

type Stats struct {
	TransferCount        int64      `json:"transfer_count"`
	BlockCount           int64      `json:"block_count"`
	LatestBlock          uint64     `json:"latest_block"`
	LatestBlockTimestamp *time.Time `json:"latest_block_timestamp,omitempty"`
}
