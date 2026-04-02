package ethrpc

import (
	"context"
	"fmt"
	"log/slog"
	"math/big"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/rpc"

	"chain-index/internal/domain"
	"chain-index/internal/observability"
	"chain-index/internal/retry"
)

const transferTopic = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"

type Client struct {
	rpc                           *rpc.Client
	policy                        retry.Policy
	metrics                       *observability.Metrics
	requestTimeout                time.Duration
	finalityFallbackConfirmations uint64
	logger                        *slog.Logger
	finalityFallbackLogOnce       sync.Once
}

type blockRPC struct {
	Number     string `json:"number"`
	Hash       string `json:"hash"`
	ParentHash string `json:"parentHash"`
	Timestamp  string `json:"timestamp"`
}

type logRPC struct {
	Address         string   `json:"address"`
	BlockHash       string   `json:"blockHash"`
	BlockNumber     string   `json:"blockNumber"`
	TransactionHash string   `json:"transactionHash"`
	LogIndex        string   `json:"logIndex"`
	Data            string   `json:"data"`
	Topics          []string `json:"topics"`
}

func NewClient(ctx context.Context, url string, policy retry.Policy, metrics *observability.Metrics, requestTimeout time.Duration, finalityFallbackConfirmations uint64, logger *slog.Logger) (*Client, error) {
	if logger == nil {
		logger = slog.Default()
	}

	rpcClient, err := rpc.DialContext(ctx, url)
	if err != nil {
		return nil, err
	}
	logger.InfoContext(ctx, "rpc.client.connected")
	return &Client{rpc: rpcClient, policy: policy, metrics: metrics, requestTimeout: requestTimeout, finalityFallbackConfirmations: finalityFallbackConfirmations, logger: logger}, nil
}

func (c *Client) Close() {
	if c != nil && c.rpc != nil {
		c.rpc.Close()
		if c.logger != nil {
			c.logger.Info("rpc.client.closed")
		}
	}
}

func (c *Client) LatestFinalizedBlock(ctx context.Context) (uint64, error) {
	for _, tag := range []string{"finalized", "safe"} {
		header, err := c.getBlockByTag(ctx, tag)
		if err == nil && header.Number != "" {
			return parseHexUint64(header.Number)
		}
	}
	c.finalityFallbackLogOnce.Do(func() {
		if c.logger != nil {
			c.logger.InfoContext(ctx, "rpc.finality.fallback", "confirmations", c.finalityFallbackConfirmations)
		}
	})
	header, err := c.getBlockByTag(ctx, "latest")
	if err != nil {
		return 0, err
	}
	number, err := parseHexUint64(header.Number)
	if err != nil {
		return 0, err
	}
	if number > c.finalityFallbackConfirmations {
		return number - c.finalityFallbackConfirmations, nil
	}
	return 0, nil
}

func (c *Client) FetchHeaders(ctx context.Context, numbers []uint64) (map[uint64]domain.Block, error) {
	if len(numbers) == 0 {
		return map[uint64]domain.Block{}, nil
	}
	ordered := append([]uint64(nil), numbers...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })

	results := make([]blockRPC, len(ordered))
	elems := make([]rpc.BatchElem, len(ordered))
	for i, number := range ordered {
		elems[i] = rpc.BatchElem{Method: "eth_getBlockByNumber", Args: []interface{}{toHex(number), false}, Result: &results[i]}
	}

	if err := c.call(ctx, "eth_getBlockByNumber(batch)", func(callCtx context.Context) error {
		return c.rpc.BatchCallContext(callCtx, elems)
	}); err != nil {
		return nil, err
	}
	out := make(map[uint64]domain.Block, len(ordered))
	for i, elem := range elems {
		if elem.Error != nil {
			return nil, elem.Error
		}
		block, err := decodeBlock(results[i])
		if err != nil {
			return nil, err
		}
		out[block.Number] = block
	}
	return out, nil
}

func (c *Client) FetchTransferLogs(ctx context.Context, from, to uint64, tokenAddresses []string) ([]domain.Transfer, error) {
	filter := map[string]any{
		"fromBlock": toHex(from),
		"toBlock":   toHex(to),
		"topics":    []any{transferTopic},
	}
	if len(tokenAddresses) == 1 {
		filter["address"] = strings.ToLower(tokenAddresses[0])
	} else if len(tokenAddresses) > 1 {
		addresses := make([]string, 0, len(tokenAddresses))
		for _, address := range tokenAddresses {
			addresses = append(addresses, strings.ToLower(address))
		}
		filter["address"] = addresses
	}

	var logs []logRPC
	if err := c.call(ctx, "eth_getLogs", func(callCtx context.Context) error {
		return c.rpc.CallContext(callCtx, &logs, "eth_getLogs", filter)
	}); err != nil {
		return nil, err
	}

	transfers := make([]domain.Transfer, 0, len(logs))
	skipped := 0
	for _, log := range logs {
		transfer, err := decodeTransferLog(log)
		if err != nil {
			skipped++
			continue
		}
		transfers = append(transfers, transfer)
	}
	if skipped > 0 && c.logger != nil {
		c.logger.WarnContext(ctx, "rpc.logs.skipped", "block_from", from, "block_to", to, "received_logs", len(logs), "skipped_logs", skipped)
	}
	return transfers, nil
}

func (c *Client) getBlockByTag(ctx context.Context, tag string) (blockRPC, error) {
	var header blockRPC
	err := c.call(ctx, "eth_getBlockByNumber", func(callCtx context.Context) error {
		return c.rpc.CallContext(callCtx, &header, "eth_getBlockByNumber", tag, false)
	})
	return header, err
}

func (c *Client) call(ctx context.Context, method string, fn func(context.Context) error) error {
	start := time.Now()
	err := c.policy.Do(ctx, func() error {
		callCtx := ctx
		cancel := func() {}
		if c.requestTimeout > 0 {
			callCtx, cancel = context.WithTimeout(ctx, c.requestTimeout)
		}
		defer cancel()
		return fn(callCtx)
	})
	if c.metrics != nil {
		c.metrics.ObserveRPC(method, time.Since(start), err != nil)
	}
	if err != nil && c.logger != nil {
		c.logger.WarnContext(ctx, "rpc.call.failed", "method", method, "duration", time.Since(start), "error", err)
	}
	return err
}

func decodeBlock(raw blockRPC) (domain.Block, error) {
	number, err := parseHexUint64(raw.Number)
	if err != nil {
		return domain.Block{}, err
	}
	ts, err := parseHexUint64(raw.Timestamp)
	if err != nil {
		return domain.Block{}, err
	}
	timestamp := time.Unix(int64(ts), 0).UTC()
	return domain.Block{
		Number:     number,
		Hash:       normalizeHex(raw.Hash),
		ParentHash: normalizeHex(raw.ParentHash),
		Timestamp:  &timestamp,
	}, nil
}

func decodeTransferLog(raw logRPC) (domain.Transfer, error) {
	if len(raw.Topics) < 3 {
		return domain.Transfer{}, fmt.Errorf("not a transfer log")
	}
	blockNumber, err := parseHexUint64(raw.BlockNumber)
	if err != nil {
		return domain.Transfer{}, err
	}
	logIndex, err := parseHexUint64(raw.LogIndex)
	if err != nil {
		return domain.Transfer{}, err
	}
	value := new(big.Int)
	if _, ok := value.SetString(strings.TrimPrefix(raw.Data, "0x"), 16); !ok {
		return domain.Transfer{}, fmt.Errorf("invalid transfer value")
	}
	return domain.Transfer{
		BlockNumber:  blockNumber,
		BlockHash:    normalizeHex(raw.BlockHash),
		TxHash:       normalizeHex(raw.TransactionHash),
		LogIndex:     logIndex,
		FromAddress:  normalizeHex(common.HexToAddress(raw.Topics[1]).Hex()),
		ToAddress:    normalizeHex(common.HexToAddress(raw.Topics[2]).Hex()),
		Value:        value.String(),
		TokenAddress: normalizeHex(raw.Address),
	}, nil
}

func parseHexUint64(raw string) (uint64, error) {
	trimmed := strings.TrimPrefix(strings.TrimSpace(raw), "0x")
	if trimmed == "" {
		return 0, nil
	}
	return strconv.ParseUint(trimmed, 16, 64)
}

func toHex(v uint64) string {
	return fmt.Sprintf("0x%x", v)
}

func normalizeHex(value string) string {
	return strings.ToLower(strings.TrimSpace(value))
}
