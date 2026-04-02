package postgres

import (
	"context"
	"embed"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/pressly/goose/v3"
)

//go:embed migrations/*.sql
var migrationFS embed.FS

func Migrate(ctx context.Context, db *sqlx.DB, logger *slog.Logger) error {
	if logger == nil {
		logger = slog.Default()
	}

	dialect := dialectForDriver(db.DriverName())
	started := time.Now()
	logger.InfoContext(ctx, "db.migrate.start", "dialect", dialect)
	goose.SetBaseFS(migrationFS)
	goose.SetDialect(dialect)
	if err := goose.UpContext(ctx, db.DB, "migrations"); err != nil {
		logger.ErrorContext(ctx, "db.migrate.failed", "dialect", dialect, "duration", time.Since(started), "error", err)
		return fmt.Errorf("apply migrations: %w", err)
	}
	logger.InfoContext(ctx, "db.migrate.complete", "dialect", dialect, "duration", time.Since(started))
	return nil
}

func dialectForDriver(driver string) string {
	switch {
	case strings.Contains(driver, "pgx"), strings.Contains(driver, "postgres"):
		return "postgres"
	case strings.Contains(driver, "sqlite"):
		return "sqlite3"
	default:
		return driver
	}
}
