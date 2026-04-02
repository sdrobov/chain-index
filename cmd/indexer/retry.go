package main

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"
)

const (
	defaultIndexerRetryDelay = 500 * time.Millisecond
	maxIndexerRetryDelay     = 30 * time.Second
	rpcQuotaRetryFloor       = 5 * time.Second
)

func runIndexerWithRetry(ctx context.Context, run func(context.Context) error, logger *slog.Logger, initialDelay time.Duration) error {
	if logger == nil {
		logger = slog.Default()
	}

	delay := initialDelay
	if delay <= 0 {
		delay = defaultIndexerRetryDelay
	}

	attempt := 0
	for {
		attempt++
		err := run(ctx)
		if err == nil {
			if attempt > 1 {
				logger.InfoContext(ctx, "indexer.retry.recovered", "attempt", attempt)
			}
			return nil
		}
		if errors.Is(err, context.Canceled) {
			return err
		}
		if !isRetryableIndexerError(err) {
			return err
		}

		wait := retryDelay(err, delay)
		logger.WarnContext(ctx, "indexer.retry", "attempt", attempt, "retry_in", wait, "error", err)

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
	if isRPCQuotaError(err) && delay < rpcQuotaRetryFloor {
		return rpcQuotaRetryFloor
	}
	return delay
}

func isRetryableIndexerError(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || isRPCQuotaError(err)
}

func isRPCQuotaError(err error) bool {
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
