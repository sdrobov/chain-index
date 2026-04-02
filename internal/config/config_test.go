package config

import (
	"os"
	"testing"
)

func TestLoadReturnsErrorWhenRequiredEnvMissing(t *testing.T) {
	baseEnv(t)

	tests := []string{"DATABASE_URL", "RPC_URL", "MODE", "START_BLOCK", "TOKEN_ADDRESSES", "BROKER_KIND"}
	for _, key := range tests {
		key := key
		t.Run(key, func(t *testing.T) {
			baseEnv(t)
			os.Unsetenv(key)

			if _, err := Load(); err == nil {
				t.Fatalf("expected error for %s", key)
			}
		})
	}
}

func TestLoadParsesConfig(t *testing.T) {
	baseEnv(t)
	t.Setenv("MODE", "live")
	t.Setenv("START_BLOCK", "123")
	t.Setenv("TOKEN_ADDRESSES", "0xA, 0xB")
	t.Setenv("BROKER_KIND", "KAFKA")
	t.Setenv("KAFKA_BROKERS", "kafka-1:9092,kafka-2:9092")
	t.Setenv("KAFKA_TOPIC", "events")
	t.Setenv("LOG_LEVEL", "DEBUG")
	t.Setenv("LOG_FORMAT", "TEXT")
	t.Setenv("RPC_FINALITY_FALLBACK_CONFIRMATIONS", "7")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.Mode != "live" || cfg.BrokerKind != "kafka" {
		t.Fatalf("unexpected normalized values: %#v", cfg)
	}
	if cfg.LogLevel != "debug" {
		t.Fatalf("unexpected log level: %s", cfg.LogLevel)
	}
	if cfg.LogFormat != "text" {
		t.Fatalf("unexpected log format: %s", cfg.LogFormat)
	}
	if cfg.StartBlock != 123 {
		t.Fatalf("unexpected start block: %d", cfg.StartBlock)
	}
	if len(cfg.TokenAddresses) != 2 || cfg.TokenAddresses[0] != "0xa" || cfg.TokenAddresses[1] != "0xb" {
		t.Fatalf("unexpected token addresses: %#v", cfg.TokenAddresses)
	}
	if len(cfg.KafkaBrokers) != 2 {
		t.Fatalf("unexpected kafka brokers: %#v", cfg.KafkaBrokers)
	}
	if cfg.KafkaTopic != "events" {
		t.Fatalf("unexpected kafka topic: %s", cfg.KafkaTopic)
	}
	if cfg.FinalityFallbackConfirmations != 7 {
		t.Fatalf("unexpected finality confirmations: %d", cfg.FinalityFallbackConfirmations)
	}
}

func TestLoadAllowsEmptyTokenAddressesWhenExplicitlySet(t *testing.T) {
	baseEnv(t)
	t.Setenv("TOKEN_ADDRESSES", "")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(cfg.TokenAddresses) != 0 {
		t.Fatalf("expected empty token list, got %#v", cfg.TokenAddresses)
	}
}

func TestLoadRejectsInvalidLogLevel(t *testing.T) {
	baseEnv(t)
	t.Setenv("LOG_LEVEL", "trace")

	if _, err := Load(); err == nil {
		t.Fatal("expected error for invalid LOG_LEVEL")
	}
}

func TestLoadRejectsInvalidLogFormat(t *testing.T) {
	baseEnv(t)
	t.Setenv("LOG_FORMAT", "pretty")

	if _, err := Load(); err == nil {
		t.Fatal("expected error for invalid LOG_FORMAT")
	}
}

func baseEnv(t *testing.T) {
	t.Helper()
	t.Setenv("DATABASE_URL", "postgres://user:pass@localhost/db")
	t.Setenv("RPC_URL", "http://localhost:8545")
	t.Setenv("MODE", "backfill")
	t.Setenv("START_BLOCK", "0")
	t.Setenv("TOKEN_ADDRESSES", "")
	t.Setenv("BROKER_KIND", "memory")
}
