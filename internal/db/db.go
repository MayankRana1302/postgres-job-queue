// Package db holds the one place that knows how to connect to PostgreSQL.
package db

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
)

// defaultURL has no password on purpose: pgx reads it from PGPASSWORD.
const defaultURL = "host=127.0.0.1 port=5432 user=postgres dbname=jobqueue_bench"

// DSN returns the connection string: the DATABASE_URL environment variable,
// or a local default.
func DSN() string {
	if v := os.Getenv("DATABASE_URL"); v != "" {
		return v
	}
	return defaultURL
}

// Connect opens one connection using DSN(). A *pgx.Conn must not be shared
// between goroutines, so every goroutine that talks to the database gets its own.
func Connect(ctx context.Context, appName string) (*pgx.Conn, error) {
	return ConnectDSN(ctx, DSN(), appName, nil)
}

// ConnectDSN is Connect with an explicit connection string and an optional
// hook that can adjust the pgx settings (for example to capture notices).
func ConnectDSN(ctx context.Context, dsn, appName string, tweak func(*pgx.ConnConfig)) (*pgx.Conn, error) {
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse connection settings: %w", err)
	}
	// Shows up in pg_stat_activity, so we can tell our processes apart.
	cfg.RuntimeParams["application_name"] = appName
	if tweak != nil {
		tweak(cfg)
	}

	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}
	return conn, nil
}
