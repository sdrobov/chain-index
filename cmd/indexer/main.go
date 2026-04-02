package main

import (
	"context"
	"errors"
	"fmt"
	"log"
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
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	rootCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := sqlx.Open("pgx", cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer db.Close()
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(4)
	db.SetConnMaxLifetime(30 * time.Minute)

	if err := postgres.Migrate(rootCtx, db); err != nil {
		return err
	}
	store := postgres.NewStore(db)

	metrics := observability.NewMetrics()
	rpcClient, err := ethrpc.NewClient(rootCtx, cfg.RPCURL, retry.Policy{
		Attempts:     cfg.RPCRetries,
		InitialDelay: cfg.RPCBackoff,
		MaxDelay:     5 * time.Second,
	}, metrics, cfg.RPCTimeout, cfg.FinalityFallbackConfirmations)
	if err != nil {
		return fmt.Errorf("connect rpc: %w", err)
	}
	defer rpcClient.Close()

	var broker ports.Broker
	switch cfg.BrokerKind {
	case "kafka":
		broker = kafka.New(cfg.KafkaBrokers, cfg.KafkaTopic)
	default:
		broker = memorybroker.New()
	}
	defer broker.Close()

	indexer := indexersvc.New(store, rpcClient, broker, cfg, metrics, log.Default())
	query := querysvc.New(store)
	handler := httpapi.NewHandler(query, func(ctx context.Context) error {
		if err := store.Ping(ctx); err != nil {
			return err
		}
		_, err := rpcClient.LatestFinalizedBlock(ctx)
		return err
	}, metrics)

	srv := &http.Server{Addr: cfg.HTTPAddr, Handler: handler}

	errCh := make(chan error, 2)
	go func() {
		if err := runIndexerWithRetry(rootCtx, indexer.Run, log.Default(), cfg.RPCBackoff); err != nil && !errors.Is(err, context.Canceled) {
			errCh <- fmt.Errorf("indexer: %w", err)
			stop()
		}
	}()
	go func() {
		log.Printf("http server listening on %s", cfg.HTTPAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("http server: %w", err)
			stop()
		}
	}()

	select {
	case err := <-errCh:
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
		return err
	case <-rootCtx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
		return nil
	}
}
