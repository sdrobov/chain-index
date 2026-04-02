package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	httpmocks "chain-index/internal/adapters/httpapi/mocks"
	"chain-index/internal/domain"
	"chain-index/internal/observability"

	"github.com/stretchr/testify/mock"
)

func TestReadyzHandler(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		handler := NewHandler(httpmocks.NewQueryService(t), nil, observability.NewMetrics(), nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
		var body map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if ok, _ := body["ok"].(bool); !ok {
			t.Fatalf("unexpected body: %#v", body)
		}
	})

	t.Run("failure", func(t *testing.T) {
		handler := NewHandler(httpmocks.NewQueryService(t), func(context.Context) error { return errors.New("not ready") }, observability.NewMetrics(), nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))

		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected 503, got %d", rec.Code)
		}
		var body map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if body["error"] != "not ready" || body["ok"] != false {
			t.Fatalf("unexpected body: %#v", body)
		}
	})
}

func TestTransfersHandler(t *testing.T) {
	ts := time.Unix(100, 0).UTC()
	svc := httpmocks.NewQueryService(t)
	svc.EXPECT().ListTransfers(mock.Anything, mock.MatchedBy(func(filter domain.TransferFilter) bool {
		return filter.Address == "0xabc"
	})).Return([]domain.Transfer{{BlockNumber: 1, TxHash: "0x1", TokenAddress: "0xaaa", Timestamp: &ts}}, nil)
	handler := NewHandler(svc, func(context.Context) error { return nil }, observability.NewMetrics(), nil)

	req := httptest.NewRequest(http.MethodGet, "/transfers?address=0xABC", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	var body map[string][]domain.Transfer
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body["items"]) != 1 {
		t.Fatalf("expected one transfer, got %d", len(body["items"]))
	}
}

func TestTransfersValidationAndFiltering(t *testing.T) {
	t.Run("requires address or token", func(t *testing.T) {
		handler := NewHandler(httpmocks.NewQueryService(t), func(context.Context) error { return nil }, observability.NewMetrics(), nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/transfers", nil))

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400, got %d", rec.Code)
		}
		var body map[string]string
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if body["error"] == "" {
			t.Fatalf("expected validation error, got %#v", body)
		}
	})

	t.Run("filters and bounds", func(t *testing.T) {
		svc := httpmocks.NewQueryService(t)
		svc.EXPECT().ListTransfers(mock.Anything, mock.MatchedBy(func(filter domain.TransferFilter) bool {
			return filter.Token == "0xabc" && filter.Limit == 500 && filter.Offset == 0
		})).Return([]domain.Transfer{{BlockNumber: 1, TxHash: "0x1"}}, nil)
		handler := NewHandler(svc, func(context.Context) error { return nil }, observability.NewMetrics(), nil)

		req := httptest.NewRequest(http.MethodGet, "/transfers?token=0xABC&limit=9999&offset=-3", nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
	})
}

func TestStatsHandler(t *testing.T) {
	svc := httpmocks.NewQueryService(t)
	svc.EXPECT().Stats(mock.Anything).Return(domain.Stats{TransferCount: 3, BlockCount: 2, LatestBlock: 9}, nil)
	handler := NewHandler(svc, func(context.Context) error { return nil }, observability.NewMetrics(), nil)

	req := httptest.NewRequest(http.MethodGet, "/stats", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	var stats domain.Stats
	if err := json.Unmarshal(rec.Body.Bytes(), &stats); err != nil {
		t.Fatal(err)
	}
	if stats.TransferCount != 3 || stats.BlockCount != 2 || stats.LatestBlock != 9 {
		t.Fatalf("unexpected stats: %#v", stats)
	}
}

func TestStatsHandlerError(t *testing.T) {
	svc := httpmocks.NewQueryService(t)
	svc.EXPECT().Stats(mock.Anything).Return(domain.Stats{}, errors.New("stats failed"))
	handler := NewHandler(svc, func(context.Context) error { return nil }, observability.NewMetrics(), nil)

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/stats", nil))

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", rec.Code)
	}
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body["error"] != "stats failed" {
		t.Fatalf("unexpected body: %#v", body)
	}
}

func TestParseBoundedInt(t *testing.T) {
	cases := []struct {
		name     string
		raw      string
		fallback int
		min      int
		max      int
		want     int
	}{
		{name: "empty", raw: "", fallback: 7, min: 1, max: 10, want: 7},
		{name: "invalid", raw: "nope", fallback: 7, min: 1, max: 10, want: 7},
		{name: "below-min", raw: "-1", fallback: 7, min: 1, max: 10, want: 1},
		{name: "above-max", raw: "11", fallback: 7, min: 1, max: 10, want: 10},
		{name: "in-range", raw: "4", fallback: 7, min: 1, max: 10, want: 4},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := parseBoundedInt(tc.raw, tc.fallback, tc.min, tc.max); got != tc.want {
				t.Fatalf("expected %d, got %d", tc.want, got)
			}
		})
	}
}

func TestWriteErrorBranches(t *testing.T) {
	cases := []struct {
		name        string
		status      int
		err         error
		wantStatus  int
		wantMessage string
	}{
		{name: "nil", status: http.StatusTeapot, err: nil, wantStatus: http.StatusTeapot, wantMessage: "unknown error"},
		{name: "canceled", status: http.StatusBadRequest, err: context.Canceled, wantStatus: http.StatusServiceUnavailable, wantMessage: "request cancelled"},
		{name: "generic", status: http.StatusBadGateway, err: errors.New("boom"), wantStatus: http.StatusBadGateway, wantMessage: "boom"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			writeError(rec, tc.status, tc.err)

			if rec.Code != tc.wantStatus {
				t.Fatalf("expected status %d, got %d", tc.wantStatus, rec.Code)
			}
			var body map[string]string
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if body["error"] != tc.wantMessage {
				t.Fatalf("unexpected body: %#v", body)
			}
		})
	}
}

func TestHandlerTransfersStatsAndReady(t *testing.T) {
	svc := httpmocks.NewQueryService(t)
	metrics := observability.NewMetrics()

	svc.On("ListTransfers", mock.Anything, mock.MatchedBy(func(filter domain.TransferFilter) bool {
		return filter.Address == "0xabc" && filter.Token == "0xdef" && filter.Limit == 500 && filter.Offset == 0
	})).Return([]domain.Transfer{{TxHash: "0x1"}}, nil)
	svc.On("Stats", mock.Anything).Return(domain.Stats{TransferCount: 1, BlockCount: 2, LatestBlock: 3}, nil)

	handler := NewHandler(svc, func(context.Context) error { return nil }, metrics, nil)

	req := httptest.NewRequest(http.MethodGet, "/transfers?address=0xABC&token=0xDEF&limit=999&offset=-1", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("unexpected status: %d", rec.Code)
	}
	var payload map[string][]domain.Transfer
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	if len(payload["items"]) != 1 {
		t.Fatalf("unexpected payload: %#v", payload)
	}

	req = httptest.NewRequest(http.MethodGet, "/stats", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("unexpected status: %d", rec.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("unexpected ready status: %d", rec.Code)
	}
}

func TestHandlerErrorsAndHelpers(t *testing.T) {
	svc := httpmocks.NewQueryService(t)
	metrics := observability.NewMetrics()
	svc.On("Stats", mock.Anything).Return(domain.Stats{}, errors.New("boom"))
	handler := NewHandler(svc, func(context.Context) error { return errors.New("not ready") }, metrics, nil)

	req := httptest.NewRequest(http.MethodGet, "/transfers", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rec.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "/stats", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", rec.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", rec.Code)
	}

	if got := parseBoundedInt("not-a-number", 7, 1, 10); got != 7 {
		t.Fatalf("unexpected fallback: %d", got)
	}
	if got := parseBoundedInt("0", 7, 1, 10); got != 1 {
		t.Fatalf("unexpected min bound: %d", got)
	}
	if got := parseBoundedInt("20", 7, 1, 10); got != 10 {
		t.Fatalf("unexpected max bound: %d", got)
	}

	rec = httptest.NewRecorder()
	writeError(rec, http.StatusInternalServerError, nil)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("unexpected status: %d", rec.Code)
	}
	rec = httptest.NewRecorder()
	writeError(rec, http.StatusInternalServerError, context.Canceled)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 for canceled context, got %d", rec.Code)
	}
}
