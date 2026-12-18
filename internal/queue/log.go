package queue

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// logStore is the append-oriented engine. The immediate path never updates or
// deletes a row:
//
//	enqueue : INSERT into jq_log
//	claim   : INSERT into jq_claim (primary key = at most one claim) and jq_lease
//	complete: INSERT into jq_done  (primary key = at most one result)
//	retry   : INSERT a new jq_log entry (or a jq_delayed row if it must wait)
//
// Space is reclaimed by dropping whole partitions once every entry in them is
// done. Nothing here leaves dead row versions, so an old snapshot cannot make
// the claim query walk over garbage. The costs are paid elsewhere: claims scan
// a moving window, delayed jobs use an ordinary table, and a long-running job
// holds back dropping its partition.
type logStore struct {
	conn *pgx.Conn
	cfg  Config

	// hint: this worker only looks at log ids above its last claim. Entries
	// below it that were skipped (locked, or committed late) are picked up by
	// other workers' lower hints or by the maintenance sweep.
	hint        int64
	hintRefresh time.Time
	planPinned  bool // planner settings applied to this connection
}

func (s *logStore) Name() string { return "log" }

const logEnqueueSQL = `/* jq:enqueue */
INSERT INTO jq_log (id, job_uid, kind, payload, attempt, max_attempts, enqueued_at, run_at)
VALUES (jq_next_log_id(), nextval('jq_uid_seq'), $1, $2, 0, $3, clock_timestamp(), clock_timestamp())
RETURNING job_uid`

const logEnqueueKeyedSQL = `/* jq:enqueue */
WITH k AS (
    INSERT INTO jq_idem (key, job_uid) VALUES ($4, nextval('jq_uid_seq'))
    ON CONFLICT (key) DO NOTHING
    RETURNING job_uid)
INSERT INTO jq_log (id, job_uid, kind, payload, attempt, max_attempts, enqueued_at, run_at)
SELECT jq_next_log_id(), k.job_uid, $1, $2, 0, $3, clock_timestamp(), clock_timestamp() FROM k
RETURNING job_uid`

const logDelayedSQL = `/* jq:enqueue */
INSERT INTO jq_delayed (job_uid, kind, payload, attempt, max_attempts, enqueued_at, run_at)
VALUES (nextval('jq_uid_seq'), $1, $2, 0, $3, clock_timestamp(), clock_timestamp() + make_interval(secs => $4::float8))
RETURNING job_uid`

const logDelayedKeyedSQL = `/* jq:enqueue */
WITH k AS (
    INSERT INTO jq_idem (key, job_uid) VALUES ($5, nextval('jq_uid_seq'))
    ON CONFLICT (key) DO NOTHING
    RETURNING job_uid)
INSERT INTO jq_delayed (job_uid, kind, payload, attempt, max_attempts, enqueued_at, run_at)
SELECT k.job_uid, $1, $2, 0, $3, clock_timestamp(), clock_timestamp() + make_interval(secs => $4::float8) FROM k
RETURNING job_uid`

func (s *logStore) Enqueue(ctx context.Context, q DBTX, p EnqueueParams) (EnqueueResult, error) {
	max := orDefaultAttempts(p.MaxAttempts)
	if p.Payload == nil {
		p.Payload = []byte{}
	}
	if p.Delay > 0 {
		return enqueueVia(ctx, q, p, logDelayedSQL, []any{p.Kind, p.Payload, max, secs(p.Delay)},
			logDelayedKeyedSQL, []any{p.Kind, p.Payload, max, secs(p.Delay), p.IdempotencyKey})
	}
	run := func() (EnqueueResult, error) {
		return enqueueVia(ctx, q, p, logEnqueueSQL, []any{p.Kind, p.Payload, max},
			logEnqueueKeyedSQL, []any{p.Kind, p.Payload, max, p.IdempotencyKey})
	}
	res, err := run()
	if !isPgCode(err, "23514") { // 23514 = no partition for this id
		return res, err
	}
	// Maintenance normally keeps partitions ahead of the id sequence. If we
	// outran it, create them ourselves and retry once. That is only possible
	// on a plain connection: a failed statement poisons the caller's transaction.
	conn, ok := q.(*pgx.Conn)
	if !ok {
		return res, ErrNoPartition
	}
	if _, perr := ensurePartitions(ctx, conn, s.cfg); perr != nil {
		return res, perr
	}
	return run()
}

// The claim. One statement: pick the oldest unclaimed entry above our hint
// (SKIP LOCKED passes over entries other workers are claiming right now),
// record the claim, record the lease, and return the entry.
//
// If two workers race for the same entry, the claim table's primary key lets
// exactly one insert win; the loser's `won` column is false and it tries again.
const logClaimSQL = `/* jq:claim */
WITH cand AS (
    SELECT l.id, l.job_uid, l.kind, l.payload, l.attempt, l.max_attempts, l.enqueued_at, l.run_at
    FROM jq_log l
    WHERE l.id > $1
      AND NOT EXISTS (SELECT 1 FROM jq_claim c WHERE c.log_id = l.id)
    ORDER BY l.id
    FOR UPDATE OF l SKIP LOCKED
    LIMIT 1),
ins AS (
    INSERT INTO jq_claim (log_id, worker) SELECT id, $2::text FROM cand
    ON CONFLICT (log_id) DO NOTHING
    RETURNING log_id),
lease AS (
    INSERT INTO jq_lease (log_id, lease_until)
    SELECT log_id, jq_lease_deadline($3::float8) FROM ins
    RETURNING 1)
SELECT cand.id, cand.job_uid, cand.kind, cand.payload, cand.attempt + 1, cand.max_attempts, cand.enqueued_at,
       extract(epoch FROM clock_timestamp() - cand.run_at)::float8,
       EXISTS (SELECT 1 FROM ins)
FROM cand`

const hintRefreshEvery = 30 * time.Second

// pinPlan sets three planner switches on the connection that runs claims.
//
// Without them PostgreSQL may plan the claim as "find every unclaimed entry
// above the hint, sort them, return the first" (a hash/merge anti join plus a
// Sort), which costs time proportional to the backlog. With them it must walk
// the log in id order and probe the claim table's primary key for each entry,
// and it stops at the first free one. Measured on 5000 candidates: 10142 vs 36
// buffer hits. The settings affect only this connection.
func (s *logStore) pinPlan(ctx context.Context) error {
	if s.planPinned {
		return nil
	}
	if _, err := s.conn.Exec(ctx, `SET enable_sort = off; SET enable_hashjoin = off; SET enable_mergejoin = off`); err != nil {
		return err
	}
	s.planPinned = true
	return nil
}

func (s *logStore) Claim(ctx context.Context, worker string, lease time.Duration) (*Job, error) {
	if err := s.pinPlan(ctx); err != nil {
		return nil, err
	}
	if time.Since(s.hintRefresh) > hintRefreshEvery {
		var from int64
		if err := s.conn.QueryRow(ctx, `SELECT val FROM jq_state WHERE name = 'sweep_from'`).Scan(&from); err != nil {
			return nil, err
		}
		s.hint = max(s.hint, from)
		s.hintRefresh = time.Now()
	}
	for try := 0; try < 3; try++ {
		j := &Job{Worker: worker}
		var waited float64
		var won bool
		err := s.conn.QueryRow(ctx, logClaimSQL, s.hint, worker, secs(lease)).
			Scan(&j.Handle, &j.UID, &j.Kind, &j.Payload, &j.Attempt, &j.MaxAttempts, &j.EnqueuedAt, &waited, &won)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		s.hint = max(s.hint, j.Handle)
		if !won {
			continue // another worker claimed it first
		}
		j.Waited = time.Duration(waited * float64(time.Second))
		return j, nil
	}
	return nil, nil
}

func (s *logStore) Complete(ctx context.Context, j *Job) (bool, error) {
	tag, err := s.conn.Exec(ctx, `/* jq:complete */
INSERT INTO jq_done (log_id, outcome) VALUES ($1, 'ok') ON CONFLICT (log_id) DO NOTHING`, j.Handle)
	if isPgCode(err, "23514") { // its partition was already dropped: it was finished long ago
		return false, nil
	}
	return tag.RowsAffected() == 1, err
}

func (s *logStore) Fail(ctx context.Context, j *Job, cause error, retryIn time.Duration) (Outcome, error) {
	msg := ""
	if cause != nil {
		msg = cause.Error()
	}
	tx, err := s.conn.Begin(ctx)
	if err != nil {
		return OutcomeLost, err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))

	tag, err := tx.Exec(ctx, `/* jq:fail */
INSERT INTO jq_done (log_id, outcome, error) VALUES ($1, 'failed', $2) ON CONFLICT (log_id) DO NOTHING`, j.Handle, msg)
	if isPgCode(err, "23514") {
		return OutcomeLost, nil
	}
	if err != nil {
		return OutcomeLost, err
	}
	if tag.RowsAffected() == 0 {
		return OutcomeLost, nil
	}
	out, err := requeueOrBury(ctx, tx, requeue{
		uid: j.UID, kind: j.Kind, payload: j.Payload, made: j.Attempt, max: j.MaxAttempts, enqueuedAt: j.EnqueuedAt,
	}, retryIn, msg)
	if err != nil {
		return OutcomeLost, err
	}
	return out, tx.Commit(ctx)
}

// requeue holds what is needed to schedule another attempt of a job.
type requeue struct {
	uid        int64
	kind       string
	payload    []byte
	made       int // attempts made so far, including the one that just failed
	max        int
	enqueuedAt time.Time
}

// requeueOrBury appends the next attempt, or dead-letters the job when it has
// no attempts left or retryIn < 0.
func requeueOrBury(ctx context.Context, q DBTX, r requeue, retryIn time.Duration, msg string) (Outcome, error) {
	if retryIn < 0 || r.made >= r.max {
		_, err := q.Exec(ctx, `INSERT INTO jq_dead (job_uid, engine, kind, payload, attempts, last_error, enqueued_at)
			VALUES ($1, 'log', $2, $3, $4, $5, $6) ON CONFLICT (engine, job_uid) DO NOTHING`,
			r.uid, r.kind, r.payload, r.made, msg, r.enqueuedAt)
		return OutcomeDead, err
	}
	if retryIn > 0 {
		_, err := q.Exec(ctx, `INSERT INTO jq_delayed (job_uid, kind, payload, attempt, max_attempts, enqueued_at, run_at)
			VALUES ($1, $2, $3, $4, $5, $6, clock_timestamp() + make_interval(secs => $7::float8))
			ON CONFLICT (job_uid) DO NOTHING`,
			r.uid, r.kind, r.payload, r.made, r.max, r.enqueuedAt, secs(retryIn))
		return OutcomeRetried, err
	}
	_, err := q.Exec(ctx, `INSERT INTO jq_log (id, job_uid, kind, payload, attempt, max_attempts, enqueued_at, run_at)
		VALUES (jq_next_log_id(), $1, $2, $3, $4, $5, $6, clock_timestamp())`,
		r.uid, r.kind, r.payload, r.made, r.max, r.enqueuedAt)
	return OutcomeRetried, err
}

// lockClaim serializes renewals and expiry for a particular log entry. It
// doesn't update the claim row. A fresh READ COMMITTED statement after the lock
// is acquired can see anything committed by the previous lock holder.
func lockClaim(ctx context.Context, tx pgx.Tx, id int64) (bool, error) {
	var one int
	err := tx.QueryRow(ctx, `SELECT 1 FROM jq_claim WHERE log_id = $1 FOR UPDATE`, id).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

func (s *logStore) Heartbeat(ctx context.Context, j *Job, lease time.Duration) (bool, error) {
	tx, err := s.conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return false, err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if ok, err := lockClaim(ctx, tx, j.Handle); err != nil || !ok {
		return false, err
	}
	tag, err := tx.Exec(ctx, `/* jq:heartbeat */
INSERT INTO jq_lease (log_id, lease_until)
SELECT $1::bigint, jq_lease_deadline($2::float8)
WHERE NOT EXISTS (SELECT 1 FROM jq_done WHERE log_id = $1)`, j.Handle, secs(lease))
	if isPgCode(err, "23514") {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

func (s *logStore) Counts(ctx context.Context) (Counts, error) {
	var c Counts
	err := s.conn.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM jq_log l WHERE NOT EXISTS (SELECT 1 FROM jq_claim c WHERE c.log_id = l.id)),
		(SELECT count(*) FROM jq_delayed),
		(SELECT count(*) FROM jq_claim c WHERE NOT EXISTS (SELECT 1 FROM jq_done d WHERE d.log_id = c.log_id)),
		(SELECT count(*) FROM jq_dead WHERE engine = 'log')`).Scan(&c.Ready, &c.Delayed, &c.Running, &c.Dead)
	return c, err
}
