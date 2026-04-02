package ethrpc

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"

	"chain-index/internal/retry"
)

type rpcRequest struct {
	JSONRPC string            `json:"jsonrpc"`
	Method  string            `json:"method"`
	Params  []json.RawMessage `json:"params"`
	ID      json.RawMessage   `json:"id"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcFailure     `json:"error,omitempty"`
	ID      json.RawMessage `json:"id"`
}

type rpcFailure struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func newRPCServer(t *testing.T, handle func(rpcRequest) (any, *rpcFailure)) *httptest.Server {
	t.Helper()

	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Fatalf("expected POST, got %s", r.Method)
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("read body: %v", err)
		}

		w.Header().Set("Content-Type", "application/json")
		if len(strings.TrimSpace(string(body))) == 0 {
			t.Fatalf("empty request body")
		}

		if strings.HasPrefix(strings.TrimSpace(string(body)), "[") {
			var reqs []rpcRequest
			if err := json.Unmarshal(body, &reqs); err != nil {
				t.Fatalf("decode batch: %v", err)
			}
			responses := make([]rpcResponse, 0, len(reqs))
			for _, req := range reqs {
				result, rpcErr := handle(req)
				responses = append(responses, rpcResponse{JSONRPC: "2.0", Result: result, Error: rpcErr, ID: req.ID})
			}
			_ = json.NewEncoder(w).Encode(responses)
			return
		}

		var req rpcRequest
		if err := json.Unmarshal(body, &req); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		result, rpcErr := handle(req)
		_ = json.NewEncoder(w).Encode(rpcResponse{JSONRPC: "2.0", Result: result, Error: rpcErr, ID: req.ID})
	}))
}

func newTestClient(t *testing.T, url string) *Client {
	t.Helper()

	client, err := NewClient(context.Background(), url, retry.Policy{Attempts: 1}, nil, time.Second, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return client
}

func TestLatestFinalizedBlock(t *testing.T) {
	t.Run("uses finalized tag", func(t *testing.T) {
		calls := 0
		server := newRPCServer(t, func(req rpcRequest) (any, *rpcFailure) {
			calls++
			if req.Method != "eth_getBlockByNumber" {
				t.Fatalf("unexpected method %s", req.Method)
			}
			var tag string
			if err := json.Unmarshal(req.Params[0], &tag); err != nil {
				t.Fatal(err)
			}
			if tag != "finalized" {
				t.Fatalf("expected finalized tag, got %q", tag)
			}
			return blockRPC{Number: "0x20"}, nil
		})
		defer server.Close()

		client := newTestClient(t, server.URL)
		got, err := client.LatestFinalizedBlock(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if got != 32 {
			t.Fatalf("expected 32, got %d", got)
		}
		if calls != 1 {
			t.Fatalf("expected one RPC call, got %d", calls)
		}
	})

	t.Run("falls back to latest and subtracts confirmations", func(t *testing.T) {
		var mu sync.Mutex
		seen := make([]string, 0, 3)
		server := newRPCServer(t, func(req rpcRequest) (any, *rpcFailure) {
			var tag string
			if err := json.Unmarshal(req.Params[0], &tag); err != nil {
				t.Fatal(err)
			}
			mu.Lock()
			seen = append(seen, tag)
			mu.Unlock()

			switch tag {
			case "finalized", "safe":
				return blockRPC{}, nil
			case "latest":
				return blockRPC{Number: "0x3"}, nil
			default:
				t.Fatalf("unexpected tag %q", tag)
				return nil, nil
			}
		})
		defer server.Close()

		client := newTestClient(t, server.URL)
		got, err := client.LatestFinalizedBlock(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if got != 1 {
			t.Fatalf("expected fallback result 1, got %d", got)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(seen) != 3 || seen[0] != "finalized" || seen[1] != "safe" || seen[2] != "latest" {
			t.Fatalf("unexpected call sequence: %#v", seen)
		}
	})

	t.Run("floors at zero", func(t *testing.T) {
		server := newRPCServer(t, func(req rpcRequest) (any, *rpcFailure) {
			var tag string
			if err := json.Unmarshal(req.Params[0], &tag); err != nil {
				t.Fatal(err)
			}
			switch tag {
			case "finalized", "safe":
				return blockRPC{}, nil
			case "latest":
				return blockRPC{Number: "0x1"}, nil
			default:
				t.Fatalf("unexpected tag %q", tag)
				return nil, nil
			}
		})
		defer server.Close()

		client := newTestClient(t, server.URL)
		got, err := client.LatestFinalizedBlock(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if got != 0 {
			t.Fatalf("expected zero floor, got %d", got)
		}
	})
}

func TestFetchHeadersBatch(t *testing.T) {
	var mu sync.Mutex
	seen := make([]uint64, 0, 2)
	server := newRPCServer(t, func(req rpcRequest) (any, *rpcFailure) {
		if req.Method != "eth_getBlockByNumber" {
			t.Fatalf("unexpected method %s", req.Method)
		}
		var tag string
		if err := json.Unmarshal(req.Params[0], &tag); err != nil {
			t.Fatal(err)
		}
		number, err := parseHexUint64(tag)
		if err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		seen = append(seen, number)
		mu.Unlock()
		return blockRPC{
			Number:     tag,
			Hash:       strings.ToUpper(fmt.Sprintf("0xhash%x", number)),
			ParentHash: strings.ToUpper(fmt.Sprintf("0xparent%x", number)),
			Timestamp:  "0x5",
		}, nil
	})
	defer server.Close()

	client := newTestClient(t, server.URL)
	got, err := client.FetchHeaders(context.Background(), []uint64{5, 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("expected 2 headers, got %d", len(got))
	}
	mu.Lock()
	defer mu.Unlock()
	if seen[0] != 2 || seen[1] != 5 {
		t.Fatalf("expected sorted batch order, got %#v", seen)
	}
	if got[2].Hash != "0xhash2" || got[2].ParentHash != "0xparent2" {
		t.Fatalf("unexpected decoded block: %#v", got[2])
	}
	if got[2].Timestamp == nil || !got[2].Timestamp.Equal(time.Unix(5, 0).UTC()) {
		t.Fatalf("unexpected timestamp: %#v", got[2].Timestamp)
	}
}

func TestFetchTransferLogs(t *testing.T) {
	cases := []struct {
		name       string
		tokens     []string
		wantFilter any
		wantLen    int
	}{
		{name: "no token filter", tokens: nil, wantFilter: nil, wantLen: 1},
		{name: "single token", tokens: []string{"0xABC"}, wantFilter: "0xabc", wantLen: 1},
		{name: "multiple tokens", tokens: []string{"0xABC", "0xDEF"}, wantFilter: []string{"0xabc", "0xdef"}, wantLen: 1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := newRPCServer(t, func(req rpcRequest) (any, *rpcFailure) {
				if req.Method != "eth_getLogs" {
					t.Fatalf("unexpected method %s", req.Method)
				}
				var filter map[string]any
				if err := json.Unmarshal(req.Params[0], &filter); err != nil {
					t.Fatal(err)
				}
				if from, _ := filter["fromBlock"].(string); from != "0x1" {
					t.Fatalf("unexpected fromBlock %v", filter["fromBlock"])
				}
				if to, _ := filter["toBlock"].(string); to != "0x2" {
					t.Fatalf("unexpected toBlock %v", filter["toBlock"])
				}
				topics, ok := filter["topics"].([]any)
				if !ok || len(topics) != 1 || topics[0] != transferTopic {
					t.Fatalf("unexpected topics %#v", filter["topics"])
				}

				switch want := tc.wantFilter.(type) {
				case nil:
					if _, ok := filter["address"]; ok {
						t.Fatalf("did not expect address filter: %#v", filter["address"])
					}
				case string:
					if got, _ := filter["address"].(string); got != want {
						t.Fatalf("expected address %q, got %#v", want, filter["address"])
					}
				case []string:
					items, ok := filter["address"].([]any)
					if !ok || len(items) != len(want) {
						t.Fatalf("expected address array, got %#v", filter["address"])
					}
					for i, item := range items {
						if got, _ := item.(string); got != want[i] {
							t.Fatalf("expected address %q at %d, got %#v", want[i], i, item)
						}
					}
				default:
					t.Fatalf("unexpected wantFilter type %T", tc.wantFilter)
				}

				return []logRPC{
					{
						Address:         "0xABCDEF1234567890ABCDEF1234567890ABCDEF12",
						BlockHash:       "0xAA",
						BlockNumber:     "0x2",
						TransactionHash: "0xBB",
						LogIndex:        "0x1",
						Data:            "0x2a",
						Topics: []string{
							transferTopic,
							strings.ToUpper(common.HexToAddress("0x1111111111111111111111111111111111111111").Hex()),
							strings.ToUpper(common.HexToAddress("0x2222222222222222222222222222222222222222").Hex()),
						},
					},
					{
						Address:         "0xBAD",
						BlockHash:       "0xCC",
						BlockNumber:     "0x2",
						TransactionHash: "0xDD",
						LogIndex:        "0x2",
						Data:            "0x2a",
						Topics:          []string{transferTopic, "0x1"},
					},
				}, nil
			})
			defer server.Close()

			client := newTestClient(t, server.URL)
			got, err := client.FetchTransferLogs(context.Background(), 1, 2, tc.tokens)
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != tc.wantLen {
				t.Fatalf("expected %d transfers, got %d", tc.wantLen, len(got))
			}
			if got[0].BlockHash != "0xaa" || got[0].TxHash != "0xbb" || got[0].FromAddress != strings.ToLower(common.HexToAddress("0x1111111111111111111111111111111111111111").Hex()) || got[0].ToAddress != strings.ToLower(common.HexToAddress("0x2222222222222222222222222222222222222222").Hex()) {
				t.Fatalf("unexpected decoded transfer: %#v", got[0])
			}
			if got[0].Value != "42" || got[0].TokenAddress != "0xabcdef1234567890abcdef1234567890abcdef12" {
				t.Fatalf("unexpected decoded transfer value: %#v", got[0])
			}
		})
	}
}

func TestDecodeHelpers(t *testing.T) {
	t.Run("parseHexUint64", func(t *testing.T) {
		if got, err := parseHexUint64(""); err != nil || got != 0 {
			t.Fatalf("expected zero, got %d err=%v", got, err)
		}
		if got, err := parseHexUint64("0x10"); err != nil || got != 16 {
			t.Fatalf("expected 16, got %d err=%v", got, err)
		}
		if _, err := parseHexUint64("0xzz"); err == nil {
			t.Fatal("expected parse failure")
		}
	})

	t.Run("decodeBlock", func(t *testing.T) {
		got, err := decodeBlock(blockRPC{Number: "0x10", Hash: " 0xABC ", ParentHash: "0xDEF", Timestamp: "0x5"})
		if err != nil {
			t.Fatal(err)
		}
		if got.Number != 16 || got.Hash != "0xabc" || got.ParentHash != "0xdef" {
			t.Fatalf("unexpected decoded block: %#v", got)
		}
		if got.Timestamp == nil || !got.Timestamp.Equal(time.Unix(5, 0).UTC()) {
			t.Fatalf("unexpected timestamp: %#v", got.Timestamp)
		}
		if _, err := decodeBlock(blockRPC{Number: "0x10", Timestamp: "not-a-hex"}); err == nil {
			t.Fatal("expected block decode failure")
		}
	})

	t.Run("decodeTransferLog", func(t *testing.T) {
		valid := logRPC{
			Address:         "0xABCDEF1234567890ABCDEF1234567890ABCDEF12",
			BlockHash:       " 0xAA ",
			BlockNumber:     "0x2",
			TransactionHash: " 0xBB ",
			LogIndex:        "0x3",
			Data:            "0x2a",
			Topics: []string{
				transferTopic,
				strings.ToUpper(common.HexToAddress("0x1111111111111111111111111111111111111111").Hex()),
				strings.ToUpper(common.HexToAddress("0x2222222222222222222222222222222222222222").Hex()),
			},
		}
		got, err := decodeTransferLog(valid)
		if err != nil {
			t.Fatal(err)
		}
		if got.BlockNumber != 2 || got.BlockHash != "0xaa" || got.TxHash != "0xbb" || got.LogIndex != 3 {
			t.Fatalf("unexpected decoded transfer: %#v", got)
		}
		if got.FromAddress != strings.ToLower(common.HexToAddress("0x1111111111111111111111111111111111111111").Hex()) || got.ToAddress != strings.ToLower(common.HexToAddress("0x2222222222222222222222222222222222222222").Hex()) {
			t.Fatalf("unexpected decoded addresses: %#v", got)
		}
		if got.Value != "42" || got.TokenAddress != "0xabcdef1234567890abcdef1234567890abcdef12" {
			t.Fatalf("unexpected decoded transfer: %#v", got)
		}

		if _, err := decodeTransferLog(logRPC{Topics: []string{transferTopic, "0x1"}}); err == nil {
			t.Fatal("expected topic failure")
		}
		if _, err := decodeTransferLog(logRPC{Topics: []string{transferTopic, "0x1", "0x2"}, Data: "0xzz", BlockNumber: "0x1", LogIndex: "0x1"}); err == nil {
			t.Fatal("expected value decode failure")
		}
	})
}
