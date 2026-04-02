package postgres

import (
	"context"
	"embed"
	"fmt"
	"strings"

	"github.com/jmoiron/sqlx"
	"github.com/pressly/goose/v3"
)

//go:embed migrations/*.sql
var migrationFS embed.FS

func Migrate(ctx context.Context, db *sqlx.DB) error {
	goose.SetBaseFS(migrationFS)
	goose.SetDialect(dialectForDriver(db.DriverName()))
	if err := goose.UpContext(ctx, db.DB, "migrations"); err != nil {
		return fmt.Errorf("apply migrations: %w", err)
	}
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
