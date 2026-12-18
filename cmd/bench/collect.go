package main

import (
	"context"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"postgres-job-queue/internal/clock"
)

// One record per attempted enqueue.
type enqRec struct {
	at    time.Duration // when the enqueue started
	delay time.Duration // started - intended start (scheduler/generator lag)
	lat   time.Duration
	ok    bool // outcome == ok (kept for compatibility)

	producer int           // which producer made the attempt
	intended time.Duration // when the schedule said it should start
	outcome  string        // ok, failed, ambiguous_cancelled, ambiguous_timeout, ambiguous_connection
	errText  string        // the error, if any, on one line
}

// One record per claim attempt (including empty ones).
type claimRec struct {
	at, dur time.Duration
	got     bool
}

// One record per finished job attempt.
type jobRec struct {
	at       time.Duration // when it finished
	waited   time.Duration // due -> claimed
	claim    time.Duration
	work     time.Duration
	complete time.Duration
	outcome  string
}

type collector struct {
	mu     sync.Mutex
	enq    []enqRec
	claims []claimRec
	jobs   []jobRec
}

func (c *collector) addEnq(r enqRec)     { c.mu.Lock(); c.enq = append(c.enq, r); c.mu.Unlock() }
func (c *collector) addClaim(r claimRec) { c.mu.Lock(); c.claims = append(c.claims, r); c.mu.Unlock() }
func (c *collector) addJob(r jobRec)     { c.mu.Lock(); c.jobs = append(c.jobs, r); c.mu.Unlock() }

// tagStat is the cumulative pg_stat_statements total for one statement tag.
type tagStat struct {
	Calls, Hit, Read int64
	ExecMs           float64
}

// sample is one reading of the database and machine.
type sample struct {
	At            time.Duration
	Tags          map[string]tagStat
	DeadTup       int64
	SizeBytes     int64
	RelFresh      bool    // DeadTup and SizeBytes were measured by this very sample (false = retained from an earlier one)
	RelAge        float64 // seconds since DeadTup and SizeBytes were measured; 0 if fresh, -1 if never measured
	HorizonAge    int64   // age (in transactions) of the oldest xmin held by any backend
	HolderPresent bool    // exactly one active holder connection
	HolderXmin    bool    // does the bench holder connection hold an xmin right now
	CPUBusy       float64 // fraction 0..1 since the previous sample; -1 if unknown
	Enqueued      int64   // cumulative successful enqueues
	Finished      int64   // cumulative finished (ok) jobs
}

// sampleSQL returns every jq_ statement's counters; classify() decides which
// are measured. Matching in Go (not in SQL) keeps it independent of whether this
// PostgreSQL version keeps comments in pg_stat_statements.query.
const sampleSQL = `
SELECT query, calls::bigint, shared_blks_hit::bigint, shared_blks_read::bigint, total_exec_time::float8
FROM pg_stat_statements
WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
  AND query ILIKE '%jq\_%'`

const sampleRelSQL = `
SELECT COALESCE(sum(n_dead_tup), 0)::bigint, COALESCE(sum(pg_total_relation_size(relid)), 0)::bigint
FROM pg_stat_user_tables WHERE relname LIKE 'jq\_%'`

const sampleHorizonSQL = `
SELECT COALESCE(max(age(backend_xmin)), 0)::bigint,
       COALESCE(bool_or(backend_xmin IS NOT NULL) FILTER (WHERE application_name = 'jq-bench-holder'), false),
       count(*) FILTER (WHERE application_name = 'jq-bench-holder' AND xact_start IS NOT NULL) = 1
FROM pg_stat_activity WHERE datname = current_database()`

// takeSample reads the statistics. It runs on its own connection.
func takeSample(ctx context.Context, conn *pgx.Conn, engine string, rc *relCache, tm *queryTimings, prevBusy, prevTotal *uint64, enq, fin func() int64) (sample, error) {
	s := sample{At: clock.Now(), Tags: map[string]tagStat{}, CPUBusy: -1}
	qStart := clock.Now()
	rows, err := conn.Query(ctx, sampleSQL)
	if err != nil {
		tm.addResult(s.At, qStatements, clock.Now()-qStart, err)
		return s, err
	}
	var ss []ssRow
	for rows.Next() {
		var r ssRow
		if err := rows.Scan(&r.Query, &r.Calls, &r.Hit, &r.Read, &r.ExecMs); err != nil {
			rows.Close()
			tm.addResult(s.At, qStatements, clock.Now()-qStart, err)
			return s, err
		}
		ss = append(ss, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		tm.addResult(s.At, qStatements, clock.Now()-qStart, err)
		return s, err
	}
	tm.add(s.At, qStatements, clock.Now()-qStart)
	s.Tags = aggregateTags(ss, engine)
	if rc.next() {
		qStart = clock.Now()
		var dead, size int64
		err := conn.QueryRow(ctx, sampleRelSQL).Scan(&dead, &size)
		tm.addResult(s.At, qRelations, clock.Now()-qStart, err)
		if err == nil {
			rc.record(s.At, dead, size)
		}
		// Keep the other measurements, and retry on the next sample if refresh failed.
	}
	s.DeadTup, s.SizeBytes, s.RelFresh, s.RelAge = rc.current(s.At)
	qStart = clock.Now()
	if err := conn.QueryRow(ctx, sampleHorizonSQL).Scan(&s.HorizonAge, &s.HolderXmin, &s.HolderPresent); err != nil {
		tm.addResult(s.At, qHorizon, clock.Now()-qStart, err)
		return s, err
	}
	tm.add(s.At, qHorizon, clock.Now()-qStart)
	if busy, total, ok := cpuTimes(); ok {
		if *prevTotal != 0 && total > *prevTotal {
			s.CPUBusy = float64(busy-*prevBusy) / float64(total-*prevTotal)
		}
		*prevBusy, *prevTotal = busy, total
	}
	s.Enqueued, s.Finished = enq(), fin()
	return s, nil
}
