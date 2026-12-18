package queue

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// rowStore is the conventional engine: one row per job in jq_jobs.
//
//	enqueue : INSERT a ready row
//	claim   : UPDATE one ready row to running (FOR UPDATE SKIP LOCKED picks it)
//	complete: DELETE the row
//	retry   : UPDATE the row back to ready with a later run_at
//
// Every UPDATE and DELETE leaves a dead row version behind until VACUUM can
// remove it. That is the cost this project measures.
type rowStore struct {
	conn *pgx.Conn
	cfg  Config
}

func (s *rowStore) Name() string { return "row" }

const rowEnqueueSQL = `/* jq:enqueue */
INSERT INTO jq_jobs (id, kind, payload, max_attempts, run_at)
VALUES (nextval('jq_uid_seq'), $1, $2, $3, now() + make_interval(secs => $4::float8))
RETURNING id`

// With an idempotency key, the key row and the job row are written by one
// statement: if the key already exists no job is inserted and no row returns.
const rowEnqueueKeyedSQL = `/* jq:enqueue */
WITH k AS (
    INSERT INTO jq_idem (key, job_uid) VALUES ($5, nextval('jq_uid_seq'))
    ON CONFLICT (key) DO NOTHING
    RETURNING job_uid)
INSERT INTO jq_jobs (id, kind, payload, max_attempts, run_at)
SELECT k.job_uid, $1, $2, $3, now() + make_interval(secs => $4::float8) FROM k
RETURNING id`

func (s *rowStore) Enqueue(ctx context.Context, q DBTX, p EnqueueParams) (EnqueueResult, error) {
	max := orDefaultAttempts(p.MaxAttempts)
	if p.Payload == nil {
		p.Payload = []byte{}
	}
	return enqueueVia(ctx, q, p, rowEnqueueSQL, []any{p.Kind, p.Payload, max, secs(p.Delay)},
		rowEnqueueKeyedSQL, []any{p.Kind, p.Payload, max, secs(p.Delay), p.IdempotencyKey})
}

// enqueueVia runs a plain or keyed enqueue statement and handles duplicates.
// Each statement is given exactly the arguments it uses.
func enqueueVia(ctx context.Context, q DBTX, p EnqueueParams, plain string, plainArgs []any, keyed string, keyedArgs []any) (EnqueueResult, error) {
	var uid int64
	if p.IdempotencyKey == "" {
		err := q.QueryRow(ctx, plain, plainArgs...).Scan(&uid)
		return EnqueueResult{UID: uid}, err
	}
	err := q.QueryRow(ctx, keyed, keyedArgs...).Scan(&uid)
	if err == nil {
		return EnqueueResult{UID: uid}, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return EnqueueResult{}, err
	}
	// The key existed: report the original job.
	err = q.QueryRow(ctx, `SELECT job_uid FROM jq_idem WHERE key = $1`, p.IdempotencyKey).Scan(&uid)
	if errors.Is(err, pgx.ErrNoRows) {
		return EnqueueResult{Duplicate: true}, nil // not visible to our snapshot; still a duplicate
	}
	return EnqueueResult{UID: uid, Duplicate: true}, err
}

// Claim a ready job and set its lease in one statement. `'ready'` is written in the
// query text (not a parameter) so the planner always uses the partial index.
const rowClaimSQL = `/* jq:claim */
UPDATE jq_jobs SET state = 'running', attempt = attempt + 1,
       locked_by = $1, lease_until = clock_timestamp() + make_interval(secs => $2::float8)
WHERE id = (SELECT id FROM jq_jobs
            WHERE state = 'ready' AND run_at <= now()
            ORDER BY run_at, id
            FOR UPDATE SKIP LOCKED
            LIMIT 1)
RETURNING id, kind, payload, attempt, max_attempts, enqueued_at,
          extract(epoch FROM clock_timestamp() - run_at)::float8`

func (s *rowStore) Claim(ctx context.Context, worker string, lease time.Duration) (*Job, error) {
	j := &Job{Worker: worker}
	var waited float64
	err := s.conn.QueryRow(ctx, rowClaimSQL, worker, secs(lease)).
		Scan(&j.Handle, &j.Kind, &j.Payload, &j.Attempt, &j.MaxAttempts, &j.EnqueuedAt, &waited)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	j.UID = j.Handle
	j.Waited = time.Duration(waited * float64(time.Second))
	return j, nil
}

// The attempt number is part of the match, so a worker that lost the job to
// a recovery (which bumps attempt on the next claim) cannot finish it.
func (s *rowStore) Complete(ctx context.Context, j *Job) (bool, error) {
	tag, err := s.conn.Exec(ctx, `/* jq:complete */
DELETE FROM jq_jobs WHERE id = $1 AND state = 'running' AND locked_by = $2 AND attempt = $3`,
		j.Handle, j.Worker, j.Attempt)
	return tag.RowsAffected() == 1, err
}

const rowFailSQL = `/* jq:fail */
WITH cur AS (
    SELECT * FROM jq_jobs
    WHERE id = $1 AND state = 'running' AND locked_by = $2 AND attempt = $3
    FOR UPDATE),
dead AS (
    DELETE FROM jq_jobs j USING cur
    WHERE j.id = cur.id AND ($6::boolean OR cur.attempt >= cur.max_attempts)
    RETURNING cur.id, cur.kind, cur.payload, cur.attempt, cur.enqueued_at),
ins AS (
    INSERT INTO jq_dead (job_uid, engine, kind, payload, attempts, last_error, enqueued_at)
    SELECT id, 'row', kind, payload, attempt, $4, enqueued_at FROM dead
    RETURNING 1),
ret AS (
    UPDATE jq_jobs j SET state = 'ready', locked_by = NULL, lease_until = NULL,
           last_error = $4, run_at = now() + make_interval(secs => $5::float8)
    FROM cur
    WHERE j.id = cur.id AND NOT $6::boolean AND cur.attempt < cur.max_attempts
    RETURNING 1)
SELECT (SELECT count(*) FROM cur), (SELECT count(*) FROM dead), (SELECT count(*) FROM ins), (SELECT count(*) FROM ret)`

func (s *rowStore) Fail(ctx context.Context, j *Job, cause error, retryIn time.Duration) (Outcome, error) {
	var owned, dead, ins, ret int
	msg := ""
	if cause != nil {
		msg = cause.Error()
	}
	err := s.conn.QueryRow(ctx, rowFailSQL, j.Handle, j.Worker, j.Attempt, msg, secs(max(retryIn, 0)), retryIn < 0).
		Scan(&owned, &dead, &ins, &ret)
	switch {
	case err != nil:
		return OutcomeLost, err
	case owned == 0:
		return OutcomeLost, nil
	case dead == 1:
		return OutcomeDead, nil
	}
	return OutcomeRetried, nil
}

func (s *rowStore) Heartbeat(ctx context.Context, j *Job, lease time.Duration) (bool, error) {
	tag, err := s.conn.Exec(ctx, `/* jq:heartbeat */
UPDATE jq_jobs SET lease_until = clock_timestamp() + make_interval(secs => $4::float8)
WHERE id = $1 AND state = 'running' AND locked_by = $2 AND attempt = $3`,
		j.Handle, j.Worker, j.Attempt, secs(lease))
	return tag.RowsAffected() == 1, err
}

// Expired leases: jobs that still have attempts go back to ready with
// exponential backoff; the rest are dead-lettered. SKIP LOCKED means two
// maintenance processes never fight over the same rows.
const rowRecoverSQL = `/* jq:maintain */
WITH exp AS (
    SELECT id FROM jq_jobs
    WHERE state = 'running' AND lease_until < clock_timestamp()
    ORDER BY lease_until LIMIT 500
    FOR UPDATE SKIP LOCKED),
dead AS (
    DELETE FROM jq_jobs j USING exp
    WHERE j.id = exp.id AND j.attempt >= j.max_attempts
    RETURNING j.id, j.kind, j.payload, j.attempt, j.enqueued_at),
ins AS (
    INSERT INTO jq_dead (job_uid, engine, kind, payload, attempts, last_error, enqueued_at)
    SELECT id, 'row', kind, payload, attempt, 'lease expired', enqueued_at FROM dead
    RETURNING 1),
ret AS (
    UPDATE jq_jobs j SET state = 'ready', locked_by = NULL, lease_until = NULL,
           last_error = 'lease expired',
           run_at = now() + make_interval(secs => least($2::float8, $1::float8 * power(2, j.attempt - 1)))
    FROM exp
    WHERE j.id = exp.id AND j.attempt < j.max_attempts
    RETURNING 1)
SELECT (SELECT count(*) FROM dead) + (SELECT count(*) FROM ret), (SELECT count(*) FROM ins)`

func (s *rowStore) Maintain(ctx context.Context) (MaintainReport, error) {
	var rep MaintainReport
	var got bool
	if err := s.conn.QueryRow(ctx, `SELECT pg_try_advisory_lock(7461001)`).Scan(&got); err != nil {
		return rep, err
	}
	if !got {
		rep.Skipped = true
		return rep, nil
	}
	defer s.conn.Exec(context.WithoutCancel(ctx), `SELECT pg_advisory_unlock(7461001)`)

	var n, _ins int
	if err := s.conn.QueryRow(ctx, rowRecoverSQL, secs(s.cfg.Backoff.Base), secs(s.cfg.Backoff.Max)).Scan(&n, &_ins); err != nil {
		return rep, err
	}
	rep.Recovered = n
	return rep, cleanIdempotency(ctx, s.conn, s.cfg)
}

// cleanIdempotency deletes keys older than the TTL, a bounded batch at a time.
func cleanIdempotency(ctx context.Context, conn *pgx.Conn, cfg Config) error {
	_, err := conn.Exec(ctx, `DELETE FROM jq_idem WHERE key IN (
		SELECT key FROM jq_idem WHERE created_at < now() - make_interval(secs => $1::float8) LIMIT 1000)`,
		secs(cfg.IdempotencyTTL))
	return err
}

func (s *rowStore) Counts(ctx context.Context) (Counts, error) {
	var c Counts
	err := s.conn.QueryRow(ctx, `SELECT
		count(*) FILTER (WHERE state = 'ready' AND run_at <= now()),
		count(*) FILTER (WHERE state = 'ready' AND run_at > now()),
		count(*) FILTER (WHERE state = 'running'),
		(SELECT count(*) FROM jq_dead WHERE engine = 'row')
		FROM jq_jobs`).Scan(&c.Ready, &c.Delayed, &c.Running, &c.Dead)
	return c, err
}
