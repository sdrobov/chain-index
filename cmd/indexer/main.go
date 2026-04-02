package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/jmoiron/sqlx"

	"chain-index/internal/adapters/broker/kafka"
	memorybroker "chain-index/internal/adapters/broker/memory"
	"chain-index/internal/adapters/ethrpc"
	"chain-index/internal/adapters/httpapi"
	"chain-index/internal/adapters/postgres"
	"chain-index/internal/config"
	"chain-index/internal/observability"
	"chain-index/internal/ports"
	"chain-index/internal/retry"
	indexersvc "chain-index/internal/usecase/indexer"
	querysvc "chain-index/internal/usecase/query"
)

func main() {
	logger := newLogger(slog.LevelInfo, "json")
	slog.SetDefault(logger)

	if err := run(logger); err != nil {
		logger.Error("app.exit", "error", err)
		os.Exit(1)
	}
}

func newLogger(level slog.Level, format string) *slog.Logger {
	options := &slog.HandlerOptions{Level: level}
	if format == "text" {
		return slog.New(slog.NewTextHandler(os.Stdout, options))
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, options))
}

func parseLogLevel(raw string) slog.Level {
	switch raw {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

func run(logger *slog.Logger) error {
	if logger == nil {
		logger = slog.Default()
	}

	cfg, err := config.Load()
	if err != nil {
		return err
	}

	logger = newLogger(parseLogLevel(cfg.LogLevel), cfg.LogFormat)

	logger = logger.With("service", "chain-index")
	slog.SetDefault(logger)

	logArgs := []any{
		"log_level", cfg.LogLevel,
		"log_format", cfg.LogFormat,
		"mode", cfg.Mode,
		"http_addr", cfg.HTTPAddr,
		"start_block", cfg.StartBlock,
		"batch_size", cfg.BatchSize,
		"poll_interval", cfg.PollInterval,
		"rpc_timeout", cfg.RPCTimeout,
		"rpc_retries", cfg.RPCRetries,
		"rpc_backoff", cfg.RPCBackoff,
		"token_count", len(cfg.TokenAddresses),
		"broker_kind", cfg.BrokerKind,
	}
	if cfg.EndBlock != nil {
		logArgs = append(logArgs, "end_block", *cfg.EndBlock)
	}
	logger.Info("app.start", logArgs...)

	rootCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	postgresLogger := logger.With("component", "postgres")
	postgresLogger.Info("db.pool.open")
	db, err := sqlx.Open("pgx", cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer db.Close()
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(4)
	db.SetConnMaxLifetime(30 * time.Minute)
	postgresLogger.Info("db.pool.ready", "max_open_conns", 8, "max_idle_conns", 4, "conn_max_lifetime", 30*time.Minute)

	if err := postgres.Migrate(rootCtx, db, postgresLogger); err != nil {
		return err
	}
	store := postgres.NewStore(db)

	metrics := observability.NewMetrics()
	rpcLogger := logger.With("component", "ethrpc")
	rpcLogger.Info("rpc.client.connect", "request_timeout", cfg.RPCTimeout, "retry_attempts", cfg.RPCRetries, "retry_backoff", cfg.RPCBackoff)
	rpcClient, err := ethrpc.NewClient(rootCtx, cfg.RPCURL, retry.Policy{
		Attempts:     cfg.RPCRetries,
		InitialDelay: cfg.RPCBackoff,
		MaxDelay:     5 * time.Second,
	}, metrics, cfg.RPCTimeout, cfg.FinalityFallbackConfirmations, rpcLogger)
	if err != nil {
		return fmt.Errorf("connect rpc: %w", err)
	}
	defer rpcClient.Close()

	var broker ports.Broker
	switch cfg.BrokerKind {
	case "kafka":
		broker = kafka.New(cfg.KafkaBrokers, cfg.KafkaTopic)
		logger.Info("broker.ready", "component", "broker", "broker_kind", "kafka", "broker_topic", cfg.KafkaTopic, "broker_count", len(cfg.KafkaBrokers))
	default:
		broker = memorybroker.New()
		logger.Info("broker.ready", "component", "broker", "broker_kind", "memory")
	}
	defer func() {
		if err := broker.Close(); err != nil {
			logger.Error("broker.close.failed", "error", err)
			return
		}
		logger.Info("broker.closed")
	}()

	indexer := indexersvc.New(store, rpcClient, broker, cfg, metrics, logger.With("component", "indexer"))
	query := querysvc.New(store)
	handler := httpapi.NewHandler(query, func(ctx context.Context) error {
		if err := store.Ping(ctx); err != nil {
			return err
		}
		_, err := rpcClient.LatestFinalizedBlock(ctx)
		return err
	}, metrics, logger.With("component", "httpapi"))

	srv := &http.Server{Addr: cfg.HTTPAddr, Handler: handler}

	errCh := make(chan error, 2)
	go func() {
		if err := runIndexerWithRetry(rootCtx, indexer.Run, logger.With("component", "indexer-supervisor"), cfg.RPCBackoff); err != nil && !errors.Is(err, context.Canceled) {
			logger.Error("indexer.supervisor.failed", "error", err)
			errCh <- fmt.Errorf("indexer: %w", err)
			stop()
			return
		}
		logger.Info("indexer.supervisor.stopped")
	}()
	go func() {
		logger.Info("http.server.start", "http_addr", cfg.HTTPAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http.server.failed", "http_addr", cfg.HTTPAddr, "error", err)
			errCh <- fmt.Errorf("http server: %w", err)
			stop()
			return
		}
		logger.Info("http.server.stopped", "http_addr", cfg.HTTPAddr)
	}()

	select {
	case err := <-errCh:
		logger.Warn("app.shutdown.error", "error", err)
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if shutdownErr := srv.Shutdown(shutdownCtx); shutdownErr != nil {
			logger.Error("http.server.shutdown.failed", "error", shutdownErr)
		}
		return err
	case <-rootCtx.Done():
		logger.Info("app.shutdown.signal", "shutdown_reason", rootCtx.Err())
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if shutdownErr := srv.Shutdown(shutdownCtx); shutdownErr != nil {
			logger.Error("http.server.shutdown.failed", "error", shutdownErr)
			return shutdownErr
		}
		logger.Info("app.stop")
		return nil
	}
}
