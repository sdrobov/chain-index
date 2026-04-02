package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"

	"chain-index/internal/domain"
	"chain-index/internal/observability"
)

type QueryService interface {
	ListTransfers(context.Context, domain.TransferFilter) ([]domain.Transfer, error)
	Stats(context.Context) (domain.Stats, error)
}

type readinessStateLogger struct {
	mu          sync.Mutex
	initialized bool
	ready       bool
	lastError   string
	logger      *slog.Logger
}

func NewHandler(query QueryService, ready func(context.Context) error, metrics *observability.Metrics, logger *slog.Logger) http.Handler {
	if logger == nil {
		logger = slog.Default()
	}

	readyLogger := &readinessStateLogger{logger: logger.With("endpoint", "/readyz")}
	mux := http.NewServeMux()
	mux.Handle("/metrics", metrics.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if ready != nil {
			if err := ready(r.Context()); err != nil {
				readyLogger.Observe(err)
				writeJSON(w, http.StatusServiceUnavailable, map[string]any{"ok": false, "error": err.Error()})
				return
			}
		}
		readyLogger.Observe(nil)
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})
	mux.HandleFunc("/stats", func(w http.ResponseWriter, r *http.Request) {
		stats, err := query.Stats(r.Context())
		if err != nil {
			logger.ErrorContext(r.Context(), "http.query.stats.failed", "path", r.URL.Path, "error", err)
			writeError(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, stats)
	})
	mux.HandleFunc("/transfers", func(w http.ResponseWriter, r *http.Request) {
		address := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("address")))
		token := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("token")))
		if address == "" && token == "" {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "address or token query param is required"})
			return
		}
		limit := parseBoundedInt(r.URL.Query().Get("limit"), 100, 1, 500)
		offset := parseBoundedInt(r.URL.Query().Get("offset"), 0, 0, 1_000_000)
		items, err := query.ListTransfers(r.Context(), domain.TransferFilter{
			Address: address,
			Token:   token,
			Limit:   limit,
			Offset:  offset,
		})
		if err != nil {
			logger.ErrorContext(r.Context(), "http.query.transfers.failed", "path", r.URL.Path, "address", address, "token", token, "limit", limit, "offset", offset, "error", err)
			writeError(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"items": items})
	})
	return mux
}

func (l *readinessStateLogger) Observe(err error) {
	ready := err == nil
	message := ""
	if err != nil {
		message = err.Error()
	}

	l.mu.Lock()
	changed := !l.initialized || l.ready != ready || l.lastError != message
	l.initialized = true
	l.ready = ready
	l.lastError = message
	l.mu.Unlock()

	if !changed || l.logger == nil {
		return
	}
	if ready {
		l.logger.Info("http.ready.state", "ready", true)
		return
	}
	l.logger.Warn("http.ready.state", "ready", false, "error", err)
}

func parseBoundedInt(raw string, fallback, min, max int) int {
	if raw == "" {
		return fallback
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return fallback
	}
	if value < min {
		return min
	}
	if value > max {
		return max
	}
	return value
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeError(w http.ResponseWriter, status int, err error) {
	if err == nil {
		writeJSON(w, status, map[string]any{"error": "unknown error"})
		return
	}
	if errors.Is(err, context.Canceled) {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "request cancelled"})
		return
	}
	writeJSON(w, status, map[string]any{"error": err.Error()})
}
