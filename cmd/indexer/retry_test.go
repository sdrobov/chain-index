package main

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"
)

func TestRunIndexerWithRetryRetriesTransientErrors(t *testing.T) {
	calls := 0
	want := errors.New("Your app has exceeded its compute units per second capacity. If you have retries enabled, you can safely ignore this message")

	err := runIndexerWithRetry(context.Background(), func(context.Context) error {
		calls++
		if calls == 1 {
			return want
		}
		return nil
	}, slog.New(slog.NewTextHandler(testWriter{t: t}, nil)), time.Millisecond)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if calls != 2 {
		t.Fatalf("expected 2 attempts, got %d", calls)
	}
}

func TestRunIndexerWithRetryReturnsFatalErrors(t *testing.T) {
	calls := 0
	want := errors.New("database failure")

	err := runIndexerWithRetry(context.Background(), func(context.Context) error {
		calls++
		return want
	}, nil, time.Millisecond)
	if !errors.Is(err, want) {
		t.Fatalf("expected fatal error, got %v", err)
	}
	if calls != 1 {
		t.Fatalf("expected one attempt, got %d", calls)
	}
}

func TestIsRpcQuotaError(t *testing.T) {
	if !isRPCQuotaError(errors.New("your app has exceeded its compute units per second capacity")) {
		t.Fatal("expected quota error")
	}
	if isRPCQuotaError(errors.New("database failure")) {
		t.Fatal("did not expect quota error")
	}
}

type testWriter struct {
	t *testing.T
}

func (w testWriter) Write(p []byte) (int, error) {
	w.t.Logf("%s", p)
	return len(p), nil
}
