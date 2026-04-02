package config

import (
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/caarlos0/env/v11"
)

type Config struct {
	DatabaseURL string `env:"DATABASE_URL"`
	RPCURL      string `env:"RPC_URL"`
	HTTPAddr    string `env:"HTTP_ADDR" envDefault:":8080"`
	LogLevel    string `env:"LOG_LEVEL" envDefault:"info"`
	LogFormat   string `env:"LOG_FORMAT" envDefault:"json"`
	Mode        string `env:"MODE"`

	StartBlock uint64  `env:"START_BLOCK"`
	EndBlock   *uint64 `env:"END_BLOCK"`

	BatchSize int `env:"BATCH_SIZE" envDefault:"500"`

	TokenAddresses []string `env:"TOKEN_ADDRESSES" envSeparator:","`

	PollInterval time.Duration `env:"POLL_INTERVAL" envDefault:"15s"`
	RPCTimeout   time.Duration `env:"RPC_TIMEOUT" envDefault:"10s"`
	RPCRetries   int           `env:"RPC_RETRIES" envDefault:"3"`
	RPCBackoff   time.Duration `env:"RPC_BACKOFF" envDefault:"500ms"`

	FinalityFallbackConfirmations uint64 `env:"RPC_FINALITY_FALLBACK_CONFIRMATIONS" envDefault:"2"`

	BrokerKind   string   `env:"BROKER_KIND"`
	KafkaBrokers []string `env:"KAFKA_BROKERS" envDefault:"localhost:9092" envSeparator:","`
	KafkaTopic   string   `env:"KAFKA_TOPIC" envDefault:"erc20-transfers"`
}

func Load() (Config, error) {
	cfg := Config{}
	if err := env.Parse(&cfg); err != nil {
		return Config{}, fmt.Errorf("parse env: %w", err)
	}

	for _, key := range []string{"DATABASE_URL", "RPC_URL", "MODE", "START_BLOCK", "TOKEN_ADDRESSES", "BROKER_KIND"} {
		if _, ok := lookupEnv(key); !ok {
			return Config{}, fmt.Errorf("%s is required", key)
		}
	}

	cfg.Mode = strings.ToLower(strings.TrimSpace(cfg.Mode))
	cfg.LogLevel = strings.ToLower(strings.TrimSpace(cfg.LogLevel))
	cfg.LogFormat = strings.ToLower(strings.TrimSpace(cfg.LogFormat))
	cfg.BrokerKind = strings.ToLower(strings.TrimSpace(cfg.BrokerKind))
	for i, value := range cfg.KafkaBrokers {
		cfg.KafkaBrokers[i] = strings.ToLower(strings.TrimSpace(value))
	}
	for i, value := range cfg.TokenAddresses {
		cfg.TokenAddresses[i] = strings.ToLower(strings.TrimSpace(value))
	}

	if cfg.DatabaseURL == "" {
		return Config{}, fmt.Errorf("DATABASE_URL is required")
	}
	if cfg.LogLevel != "debug" && cfg.LogLevel != "info" && cfg.LogLevel != "warn" && cfg.LogLevel != "error" {
		return Config{}, fmt.Errorf("LOG_LEVEL must be debug, info, warn, or error")
	}
	if cfg.LogFormat != "json" && cfg.LogFormat != "text" {
		return Config{}, fmt.Errorf("LOG_FORMAT must be json or text")
	}
	if cfg.Mode != "backfill" && cfg.Mode != "live" {
		return Config{}, fmt.Errorf("MODE must be backfill or live")
	}
	if cfg.BrokerKind != "memory" && cfg.BrokerKind != "kafka" {
		return Config{}, fmt.Errorf("BROKER_KIND must be memory or kafka")
	}
	if cfg.RPCRetries < 1 {
		cfg.RPCRetries = 1
	}
	if cfg.HTTPAddr == "" {
		cfg.HTTPAddr = ":8080"
	}
	if len(cfg.KafkaBrokers) == 0 {
		cfg.KafkaBrokers = []string{"localhost:9092"}
	}
	if cfg.KafkaTopic == "" {
		cfg.KafkaTopic = "erc20-transfers"
	}

	return cfg, nil
}

func lookupEnv(key string) (string, bool) {
	value, ok := os.LookupEnv(key)
	return value, ok
}
