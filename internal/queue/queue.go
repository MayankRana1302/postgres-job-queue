// Package queue is a PostgreSQL-backed job queue with two interchangeable
// storage engines:
//
//	"row" - one row per job, claimed with FOR UPDATE SKIP LOCKED (the
//	        conventional design).
//	"log" - append-oriented: jobs, claims and results are inserted, never
//	        updated or deleted; old partitions are dropped whole.
//
// Both engines implement Store, so workers, the CLI and the benchmarks are
// identical for both. Guarantee: at-least-once delivery.
package queue

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// DBTX is what Enqueue needs from the database. Both *pgx.Conn and pgx.Tx
// satisfy it, so a job can be enqueued inside the caller's own transaction:
// if that transaction rolls back, the job never existed.
type DBTX interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// EnqueueParams describes a new job.
type EnqueueParams struct {
	Kind           string        // chooses the handler
	Payload        []byte        // opaque to the queue
	Delay          time.Duration // run no earlier than this long from now
	MaxAttempts    int           // 0 means DefaultMaxAttempts
	IdempotencyKey string        // same key within the TTL = same job
}

// DefaultMaxAttempts is used when EnqueueParams.MaxAttempts is 0.
const DefaultMaxAttempts = 5

// EnqueueResult reports what Enqueue did.
type EnqueueResult struct {
	UID       int64 // stable job identity
	Duplicate bool  // true if the idempotency key already existed
}

// Job is a claimed job as seen by a handler.
type Job struct {
	Handle      int64 // engine-specific handle used for Complete/Fail/Heartbeat
	UID         int64
	Kind        string
	Payload     []byte
	Attempt     int // 1 on the first run
	MaxAttempts int
	EnqueuedAt  time.Time
	Waited      time.Duration // how long it was due before being claimed
	Worker      string
}

// Outcome is what Fail did with the job.
type Outcome int

const (
	OutcomeRetried Outcome = iota // scheduled for another attempt
	OutcomeDead                   // moved to the dead-letter table
	OutcomeLost                   // we no longer owned the job; nothing changed
)

func (o Outcome) String() string {
	return [...]string{"retried", "dead", "lost"}[o]
}

// Counts is a snapshot for `jq status`. It scans tables, so it is for humans.
type Counts struct {
	Ready, Delayed, Running, Dead int64
}

// MaintainReport says what one maintenance pass did.
type MaintainReport struct {
	Skipped         bool // another process held the maintenance lock
	Promoted        int  // delayed jobs made ready (log engine)
	Recovered       int  // expired leases put back or dead-lettered
	Swept           int  // stragglers re-appended (log engine)
	PartitionsAdded int
	PartitionsDrop  int
}

// Store is one connection's view of a queue engine. It is not safe for use by
// several goroutines at once, because it owns a *pgx.Conn.
type Store interface {
	Name() string
	Enqueue(ctx context.Context, q DBTX, p EnqueueParams) (EnqueueResult, error)
	// Claim returns nil, nil when nothing is ready.
	Claim(ctx context.Context, worker string, lease time.Duration) (*Job, error)
	// Complete reports whether we still owned the job. false = result discarded.
	Complete(ctx context.Context, j *Job) (bool, error)
	// Fail records a failed attempt. retryIn < 0 means "never retry".
	Fail(ctx context.Context, j *Job, cause error, retryIn time.Duration) (Outcome, error)
	// Heartbeat extends the lease; false means we lost the job.
	Heartbeat(ctx context.Context, j *Job, lease time.Duration) (bool, error)
	Maintain(ctx context.Context) (MaintainReport, error)
	Counts(ctx context.Context) (Counts, error)
}

// Config holds settings shared by both engines.
type Config struct {
	Backoff        Backoff
	IdempotencyTTL time.Duration // default 24h

	// Log engine only.
	PartitionSize   int64         // ids per partition, default 100000
	PartitionsAhead int           // partitions created in advance, default 3
	Grace           time.Duration // minimum age for straggler sweep and partition retirement, default 10s
}

func (c Config) withDefaults() Config {
	if c.Backoff.Base == 0 {
		c.Backoff = DefaultBackoff
	}
	if c.IdempotencyTTL == 0 {
		c.IdempotencyTTL = 24 * time.Hour
	}
	if c.PartitionSize == 0 {
		c.PartitionSize = 100000
	}
	if c.PartitionsAhead == 0 {
		c.PartitionsAhead = 3
	}
	if c.Grace == 0 {
		c.Grace = 10 * time.Second
	}
	return c
}

// Engines lists the valid engine names.
var Engines = []string{"row", "log"}

// New builds a Store for the named engine on conn.
func New(engine string, conn *pgx.Conn, cfg Config) (Store, error) {
	cfg = cfg.withDefaults()
	switch engine {
	case "row":
		return &rowStore{conn: conn, cfg: cfg}, nil
	case "log":
		return &logStore{conn: conn, cfg: cfg}, nil
	}
	return nil, fmt.Errorf("unknown engine %q (want row or log)", engine)
}

// ErrNoPartition means the log engine had no partition for a new id. The
// maintenance loop normally creates partitions ahead of time.
var ErrNoPartition = errors.New("no partition for new job id; is maintenance running?")

// permanentError marks a failure that must not be retried.
type permanentError struct{ err error }

func (p permanentError) Error() string { return p.err.Error() }
func (p permanentError) Unwrap() error { return p.err }

// Permanent wraps err so the worker sends the job straight to the dead-letter
// table instead of retrying it.
func Permanent(err error) error { return permanentError{err} }

func isPermanent(err error) bool {
	var p permanentError
	return errors.As(err, &p)
}

func isPgCode(err error, code string) bool {
	var pe *pgconn.PgError
	return errors.As(err, &pe) && pe.Code == code
}

func secs(d time.Duration) float64 { return d.Seconds() }

func orDefaultAttempts(n int) int {
	if n <= 0 {
		return DefaultMaxAttempts
	}
	return n
}
