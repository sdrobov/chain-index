package main

import (
	"context"
	"errors"
	"log"
	"strings"
	"time"
)

const (
	defaultIndexerRetryDelay = 500 * time.Millisecond
	maxIndexerRetryDelay     = 30 * time.Second
	rpcQuotaRetryFloor       = 5 * time.Second
)

func runIndexerWithRetry(ctx context.Context, run func(context.Context) error, logger *log.Logger, initialDelay time.Duration) error {
	delay := initialDelay
	if delay <= 0 {
		delay = defaultIndexerRetryDelay
	}

	for {
		err := run(ctx)
		if err == nil || errors.Is(err, context.Canceled) {
			return err
		}
		if !isRetryableIndexerError(err) {
			return err
		}

		wait := retryDelay(err, delay)
		if logger != nil {
			logger.Printf("temporary indexer error: %v; retrying in %s", err, wait)
		}

		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}

		delay *= 2
		if delay > maxIndexerRetryDelay {
			delay = maxIndexerRetryDelay
		}
	}
}

func retryDelay(err error, base time.Duration) time.Duration {
	delay := base
	if delay <= 0 {
		delay = defaultIndexerRetryDelay
	}
	if isRpcQuotaError(err) && delay < rpcQuotaRetryFloor {
		return rpcQuotaRetryFloor
	}
	return delay
}

func isRetryableIndexerError(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || isRpcQuotaError(err)
}

func isRpcQuotaError(err error) bool {
	if err == nil {
		return false
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "compute units per second capacity") ||
		strings.Contains(message, "exceeded its compute units") ||
		strings.Contains(message, "rate limit") ||
		strings.Contains(message, "too many requests") ||
		strings.Contains(message, "temporarily unavailable")
}
