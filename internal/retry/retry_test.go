package retry

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestDoSucceedsOnFirstAttemptWithDefaults(t *testing.T) {
	policy := Policy{}
	called := 0
	if err := policy.Do(context.Background(), func() error {
		called++
		return nil
	}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if called != 1 {
		t.Fatalf("expected one attempt, got %d", called)
	}
}

func TestDoRetriesUntilSuccess(t *testing.T) {
	policy := Policy{Attempts: 3, InitialDelay: time.Millisecond, MaxDelay: 2 * time.Millisecond}
	called := 0
	want := errors.New("boom")
	err := policy.Do(context.Background(), func() error {
		called++
		if called < 3 {
			return want
		}
		return nil
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if called != 3 {
		t.Fatalf("expected 3 attempts, got %d", called)
	}
}

func TestDoStopsWhenContextCancelled(t *testing.T) {
	policy := Policy{Attempts: 5, InitialDelay: time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := policy.Do(ctx, func() error {
		t.Fatal("should not be called")
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context canceled, got %v", err)
	}
}
