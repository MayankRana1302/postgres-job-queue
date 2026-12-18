// dbcheck verifies PostgreSQL connectivity and the legacy workload schema.
package main

import (
	"context"
	"fmt"
	"os"

	"postgres-job-queue/internal/clock"
	"postgres-job-queue/internal/db"
)

func main() {
	if err := run(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, "dbcheck failed:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	conn, err := db.Connect(ctx, "jq-dbcheck")
	if err != nil {
		return err
	}
	defer conn.Close(ctx)

	var version, database string
	var hasTable, hasExtension bool
	err = conn.QueryRow(ctx, `
		SELECT current_setting('server_version'),
		       current_database(),
		       to_regclass('jobs') IS NOT NULL,
		       EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_stat_statements')`,
	).Scan(&version, &database, &hasTable, &hasExtension)
	if err != nil {
		return fmt.Errorf("query setup: %w", err)
	}

	fmt.Println("PostgreSQL version:   ", version)
	fmt.Println("database:             ", database)
	fmt.Println("jobs table:           ", hasTable)
	fmt.Println("pg_stat_statements:   ", hasExtension)
	fmt.Println("clock resolution:     ", clock.Resolution())
	if !hasTable || !hasExtension {
		return fmt.Errorf("setup is incomplete")
	}
	return nil
}
