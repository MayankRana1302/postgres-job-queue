package queue

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
)

// RunMaintenance calls Store.Maintain every `every` until ctx is cancelled. It
// uses one dedicated connection and reconnects if that connection fails. Any
// number of processes may run it: a database lock lets one pass run at a time.
func RunMaintenance(ctx context.Context, engine string, connect func(context.Context, string) (*pgx.Conn, error),
	cfg Config, every time.Duration, lg *slog.Logger) {
	if lg == nil {
		lg = slog.New(slog.DiscardHandler)
	}
	var conn *pgx.Conn
	defer func() {
		if conn != nil {
			conn.Close(context.WithoutCancel(ctx))
		}
	}()
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		if conn == nil || conn.IsClosed() {
			c, err := connect(ctx, "jq-maintenance")
			if err != nil {
				lg.Warn("maintenance connect failed", "err", err)
				sleep(ctx, time.Second)
				if ctx.Err() != nil {
					return
				}
				continue
			}
			conn = c
		}
		store, _ := New(engine, conn, cfg)
		dbctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 60*time.Second)
		rep, err := store.Maintain(dbctx)
		cancel()
		if err != nil {
			lg.Warn("maintenance failed", "err", err)
			conn.Close(context.WithoutCancel(ctx))
			conn = nil
		} else if rep.Recovered+rep.Swept+rep.Promoted+rep.PartitionsAdded+rep.PartitionsDrop > 0 {
			lg.Info("maintenance", "recovered", rep.Recovered, "swept", rep.Swept, "promoted", rep.Promoted,
				"partitions_added", rep.PartitionsAdded, "partitions_dropped", rep.PartitionsDrop)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
