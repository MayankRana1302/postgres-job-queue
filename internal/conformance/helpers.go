package conformance

import (
	"context"

	"github.com/jackc/pgx/v5"

	"postgres-job-queue/internal/db"
)

func dbConnect(ctx context.Context, dsn, app string) (*pgx.Conn, error) {
	return db.ConnectDSN(ctx, dsn, app, nil)
}
