package queue

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// The four partitioned tables of the log engine share one id range per partition.
var logParents = []string{"jq_log", "jq_claim", "jq_lease", "jq_done"}

const (
	maintainLockKey  = 7461003 // only one maintenance pass at a time
	partitionLockKey = 7461002 // only one process creates partitions at a time
)

// ensurePartitions creates the partition holding the current id and the
// next cfg.PartitionsAhead ones. It returns how many partitions it created.
func ensurePartitions(ctx context.Context, conn *pgx.Conn, cfg Config) (int, error) {
	cfg = cfg.withDefaults()
	size, err := partitionSize(ctx, conn, cfg.PartitionSize)
	if err != nil {
		return 0, err
	}
	cfg.PartitionSize = size
	var last int64
	if err := conn.QueryRow(ctx, `SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM jq_log_seq`).Scan(&last); err != nil {
		return 0, err
	}
	cur := last / cfg.PartitionSize
	added := 0
	for n := cur; n <= cur+int64(cfg.PartitionsAhead); n++ {
		created, err := createPartition(ctx, conn, n, cfg.PartitionSize)
		if err != nil {
			return added, err
		}
		if created {
			added++
		}
	}
	return added, nil
}

// partitionSize returns the partition width stored in the database, saving
// def there the first time. The width is a property of the data, so every
// process must use the stored value, whatever its own configuration says.
func partitionSize(ctx context.Context, conn *pgx.Conn, def int64) (int64, error) {
	var size int64
	err := conn.QueryRow(ctx, `INSERT INTO jq_state (name, val) VALUES ('partition_size', $1)
		ON CONFLICT (name) DO UPDATE SET name = jq_state.name RETURNING val`, def).Scan(&size)
	return size, err
}

func partName(parent string, n int64) string { return parent + "_p" + strconv.FormatInt(n, 10) }

// createPartition makes partition n of all four tables, or does nothing if it
// exists. All names and numbers are generated here, never from user input.
func createPartition(ctx context.Context, conn *pgx.Conn, n, size int64) (bool, error) {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, partitionLockKey); err != nil {
		return false, err
	}
	var exists bool
	if err := tx.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, partName("jq_log", n)).Scan(&exists); err != nil {
		return false, err
	}
	if exists {
		return false, nil
	}
	lo, hi := n*size, (n+1)*size
	for _, parent := range logParents {
		child := partName(parent, n)
		stmts := []string{
			fmt.Sprintf(`CREATE TABLE %s (LIKE %s INCLUDING DEFAULTS INCLUDING INDEXES INCLUDING CONSTRAINTS)`, child, parent),
			fmt.Sprintf(`ALTER TABLE %s ATTACH PARTITION %s FOR VALUES FROM (%d) TO (%d)`, parent, child, lo, hi),
		}
		for _, st := range stmts {
			if _, err := tx.Exec(ctx, st); err != nil {
				return false, fmt.Errorf("%s: %w", st, err)
			}
		}
	}
	return true, tx.Commit(ctx)
}

// listPartitions returns the partition numbers of jq_log, oldest first.
func listPartitions(ctx context.Context, conn *pgx.Conn) ([]int64, error) {
	rows, err := conn.Query(ctx, `SELECT c.relname FROM pg_inherits i
		JOIN pg_class c ON c.oid = i.inhrelid JOIN pg_class p ON p.oid = i.inhparent
		WHERE p.oid = to_regclass('jq_log')`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		if n, err := strconv.ParseInt(strings.TrimPrefix(name, "jq_log_p"), 10, 64); err == nil {
			out = append(out, n)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, rows.Err()
}

// dropPartition removes partition n of all four tables. DETACH ... CONCURRENTLY
// does not block inserts into the other partitions; it cannot run inside a
// transaction block, so these are separate statements.
func dropPartition(ctx context.Context, conn *pgx.Conn, n int64) error {
	for _, parent := range logParents {
		child := partName(parent, n)
		var pending bool
		err := conn.QueryRow(ctx, `SELECT inhdetachpending FROM pg_inherits
			WHERE inhparent = to_regclass($1) AND inhrelid = to_regclass($2)`, parent, child).Scan(&pending)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			// A previous pass may have detached the table, or already dropped it.
		case err != nil:
			return err
		default:
			mode := "CONCURRENTLY"
			if pending {
				mode = "FINALIZE"
			}
			if _, err := conn.Exec(ctx, fmt.Sprintf(`ALTER TABLE %s DETACH PARTITION %s %s`, parent, child, mode)); err != nil {
				return err
			}
		}
		if _, err := conn.Exec(ctx, fmt.Sprintf(`DROP TABLE IF EXISTS %s`, child)); err != nil {
			return err
		}
	}
	// Clear the durable retirement marker only when all four tables are gone.
	_, err := conn.Exec(ctx, `UPDATE jq_state SET val = -1 WHERE name = 'retire_partition'`)
	return err
}

func finishPendingRetirement(ctx context.Context, conn *pgx.Conn) error {
	var n int64
	if err := conn.QueryRow(ctx, `SELECT val FROM jq_state WHERE name = 'retire_partition'`).Scan(&n); err != nil {
		return err
	}
	if n < 0 {
		return nil
	}
	return dropPartition(ctx, conn, n)
}

func (s *logStore) Maintain(ctx context.Context) (MaintainReport, error) {
	var rep MaintainReport
	var got bool
	if err := s.conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, maintainLockKey).Scan(&got); err != nil {
		return rep, err
	}
	if !got {
		rep.Skipped = true
		return rep, nil
	}
	defer s.conn.Exec(context.WithoutCancel(ctx), `SELECT pg_advisory_unlock($1)`, maintainLockKey)

	var err error
	if err := finishPendingRetirement(ctx, s.conn); err != nil {
		return rep, fmt.Errorf("resume partition retirement: %w", err)
	}
	if rep.PartitionsAdded, err = ensurePartitions(ctx, s.conn, s.cfg); err != nil {
		return rep, fmt.Errorf("ensure partitions: %w", err)
	}
	// Read the sequence/time first, on an autocommit connection. The following
	// INSERT gets a *new* transaction id, greater than every xid assigned before
	// those observations. A snapshot's xmin reaching that id proves the earlier
	// transactions have finished, even if they exceeded Grace.
	var observedAt time.Time
	var observedID int64
	if err = s.conn.QueryRow(ctx, `SELECT clock_timestamp(), CASE WHEN is_called THEN last_value ELSE 0 END FROM jq_log_seq`).
		Scan(&observedAt, &observedID); err != nil {
		return rep, fmt.Errorf("read tick: %w", err)
	}
	if _, err = s.conn.Exec(ctx, `INSERT INTO jq_tick (at, seq_val, xid_cutoff) VALUES ($1, $2, pg_current_xact_id())`, observedAt, observedID); err != nil {
		return rep, fmt.Errorf("tick: %w", err)
	}
	if _, err = s.conn.Exec(ctx, `DELETE FROM jq_tick WHERE at < clock_timestamp() - interval '1 hour'`); err != nil {
		return rep, fmt.Errorf("tick cleanup: %w", err)
	}
	var safe int64
	var safeTime time.Time
	if err = s.conn.QueryRow(ctx, `SELECT
		COALESCE(max(seq_val) FILTER (WHERE at < clock_timestamp() - make_interval(secs => $1::float8)), 0),
		COALESCE(max(at), 'epoch'::timestamptz)
		FROM jq_tick WHERE xid_cutoff <= pg_snapshot_xmin(pg_current_snapshot())`, secs(s.cfg.Grace)).Scan(&safe, &safeTime); err != nil {
		return rep, err
	}
	if rep.Promoted, err = s.promoteDelayed(ctx); err != nil {
		return rep, fmt.Errorf("promote delayed: %w", err)
	}
	if rep.Recovered, err = s.recoverExpired(ctx, safeTime); err != nil {
		return rep, fmt.Errorf("recover expired: %w", err)
	}
	if rep.Swept, err = s.sweep(ctx, safe); err != nil {
		return rep, fmt.Errorf("sweep: %w", err)
	}
	if rep.PartitionsDrop, err = s.rotate(ctx, safe); err != nil {
		return rep, fmt.Errorf("rotate: %w", err)
	}
	return rep, cleanIdempotency(ctx, s.conn, s.cfg)
}

// promoteDelayed moves due jobs from jq_delayed into the log, in due order.
func (s *logStore) promoteDelayed(ctx context.Context) (int, error) {
	tag, err := s.conn.Exec(ctx, `/* jq:maintain */
WITH due AS (
    DELETE FROM jq_delayed WHERE job_uid IN (
        SELECT job_uid FROM jq_delayed WHERE run_at <= clock_timestamp()
        ORDER BY run_at LIMIT 1000 FOR UPDATE SKIP LOCKED)
    RETURNING job_uid, kind, payload, attempt, max_attempts, enqueued_at, run_at)
INSERT INTO jq_log (id, job_uid, kind, payload, attempt, max_attempts, enqueued_at, run_at)
SELECT jq_next_log_id(), job_uid, kind, payload, attempt, max_attempts, enqueued_at, run_at
FROM due ORDER BY run_at`)
	return int(tag.RowsAffected()), err
}

// recoverExpired handles leases that ran out. A lease is eligible once it expires. The scan
// can look ahead of its durable watermark, but cannot advance past a tick
// until every transaction that could have produced an earlier lease is done. If the job has no result and no later lease row, we try to
// record 'expired' in jq_done. Only the process whose insert wins goes on to
// requeue the job, and a stale worker's later Complete loses the same race.
func (s *logStore) recoverExpired(ctx context.Context, safeTime time.Time) (int, error) {
	var from, upto time.Time
	if err := s.conn.QueryRow(ctx, `SELECT (SELECT ts FROM jq_state WHERE name = 'recover_ts'), clock_timestamp()`).Scan(&from, &upto); err != nil {
		return 0, err
	}
	const limit = 500
	ids, err := collectInt64s(ctx, s.conn, `SELECT DISTINCT le.log_id FROM jq_lease le
		WHERE le.lease_until > $1 AND le.lease_until <= $2
		  AND NOT EXISTS (SELECT 1 FROM jq_done d WHERE d.log_id = le.log_id)
		  AND NOT EXISTS (SELECT 1 FROM jq_lease l2 WHERE l2.log_id = le.log_id AND l2.lease_until > $2)
		LIMIT $3`, from, upto, limit)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, id := range ids {
		ok, err := s.expireOne(ctx, id)
		if err != nil {
			return n, err
		}
		if ok {
			n++
		}
	}
	if len(ids) < limit {
		// Uncommitted lease rows were invisible to the scan. Keep the watermark
		// behind them, but recover already-visible expired leases immediately.
		if safeTime.After(upto) {
			safeTime = upto
		}
		_, err = s.conn.Exec(ctx, `UPDATE jq_state SET ts = GREATEST(ts, $1) WHERE name = 'recover_ts'`, safeTime)
	}
	return n, err
}

func (s *logStore) expireOne(ctx context.Context, id int64) (bool, error) {
	tx, err := s.conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return false, err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if ok, err := lockClaim(ctx, tx, id); err != nil || !ok {
		return false, err
	}
	// A heartbeat may have committed after recoverExpired selected this id.
	// Recheck under the same claim lock that renewals take.
	tag, err := tx.Exec(ctx, `INSERT INTO jq_done (log_id, outcome, error)
		SELECT $1::bigint, 'expired', 'lease expired'
		WHERE NOT EXISTS (
			SELECT 1 FROM jq_lease WHERE log_id = $1 AND lease_until > clock_timestamp())
		ON CONFLICT (log_id) DO NOTHING`, id)
	if isPgCode(err, "23514") {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() == 0 {
		return false, nil // renewed, finished or recovered by someone else
	}
	var r requeue
	var attempt int
	if err := tx.QueryRow(ctx, `SELECT job_uid, kind, payload, attempt, max_attempts, enqueued_at FROM jq_log WHERE id = $1`, id).
		Scan(&r.uid, &r.kind, &r.payload, &attempt, &r.max, &r.enqueuedAt); err != nil {
		return false, err
	}
	r.made = attempt + 1
	delay := s.cfg.Backoff.Delay(r.made, nil)
	if _, err := requeueOrBury(ctx, tx, r, delay, "lease expired"); err != nil {
		return false, err
	}
	return true, tx.Commit(ctx)
}

// sweep re-appends stragglers: entries that are below the newest claim and
// still unclaimed after Grace. They exist when a producer's transaction
// committed late (its id was allocated before others that were already
// claimed) or a claim transaction was abandoned. Each is marked claimed and
// done ('moved') and copied to the head of the log. It also advances
// sweep_from, the lowest id that can still hold such an entry.
func (s *logStore) sweep(ctx context.Context, safe int64) (int, error) {
	var from, maxClaimed int64
	if err := s.conn.QueryRow(ctx, `SELECT val FROM jq_state WHERE name = 'sweep_from'`).Scan(&from); err != nil {
		return 0, err
	}
	if err := s.conn.QueryRow(ctx, `SELECT COALESCE(max(log_id), 0) FROM jq_claim`).Scan(&maxClaimed); err != nil {
		return 0, err
	}
	rows, err := s.conn.Query(ctx, `/* jq:maintain */
SELECT l.id, l.job_uid, l.kind, l.payload, l.attempt, l.max_attempts, l.enqueued_at
FROM jq_log l
WHERE l.id > $1 AND l.id < $2
  AND l.appended_at < clock_timestamp() - make_interval(secs => $3::float8)
  AND NOT EXISTS (SELECT 1 FROM jq_claim c WHERE c.log_id = l.id)
ORDER BY l.id LIMIT 200`, from, maxClaimed, secs(s.cfg.Grace))
	if err != nil {
		return 0, err
	}
	type straggler struct {
		id int64
		r  requeue
		at int
	}
	var found []straggler
	for rows.Next() {
		var st straggler
		if err := rows.Scan(&st.id, &st.r.uid, &st.r.kind, &st.r.payload, &st.at, &st.r.max, &st.r.enqueuedAt); err != nil {
			rows.Close()
			return 0, err
		}
		found = append(found, st)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}

	moved := 0
	for _, st := range found {
		ok, err := s.moveOne(ctx, st.id, st.r, st.at)
		if err != nil {
			return moved, err
		}
		if ok {
			moved++
		}
	}

	// Advance sweep_from to just below the first entry that is still unclaimed
	// (or to the newest claim), but never past ids that might still commit.
	var first *int64
	if err := s.conn.QueryRow(ctx, `SELECT min(l.id) FROM jq_log l
		WHERE l.id > $1 AND l.id <= $2 AND NOT EXISTS (SELECT 1 FROM jq_claim c WHERE c.log_id = l.id)`,
		from, maxClaimed).Scan(&first); err != nil {
		return moved, err
	}
	target := maxClaimed
	if first != nil {
		target = *first - 1
	}
	next := max(min(target, safe), from)
	if next != from {
		_, err = s.conn.Exec(ctx, `UPDATE jq_state SET val = $1 WHERE name = 'sweep_from'`, next)
	}
	return moved, err
}

func (s *logStore) moveOne(ctx context.Context, id int64, r requeue, attempt int) (bool, error) {
	tx, err := s.conn.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	tag, err := tx.Exec(ctx, `INSERT INTO jq_claim (log_id, worker) VALUES ($1, 'sweeper') ON CONFLICT (log_id) DO NOTHING`, id)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() == 0 {
		return false, nil // a worker got it after all
	}
	if _, err := tx.Exec(ctx, `INSERT INTO jq_done (log_id, outcome) VALUES ($1, 'moved')`, id); err != nil {
		return false, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO jq_log (id, job_uid, kind, payload, attempt, max_attempts, enqueued_at, run_at)
		VALUES (jq_next_log_id(), $1, $2, $3, $4, $5, $6, clock_timestamp())`,
		r.uid, r.kind, r.payload, attempt, r.max, r.enqueuedAt); err != nil {
		return false, err
	}
	return true, tx.Commit(ctx)
}

// rotate drops the oldest partitions that cannot receive more entries
// (every id in them is older than the safe bound) and where every entry has a
// result. A job that runs for a long time therefore keeps its partition alive.
func (s *logStore) rotate(ctx context.Context, safe int64) (int, error) {
	parts, err := listPartitions(ctx, s.conn)
	if err != nil {
		return 0, err
	}
	size, err := partitionSize(ctx, s.conn, s.cfg.PartitionSize)
	if err != nil {
		return 0, err
	}
	dropped := 0
	for _, n := range parts {
		if (n+1)*size-1 > safe || dropped >= 3 {
			break
		}
		var blocked bool
		q := fmt.Sprintf(`SELECT EXISTS (SELECT 1 FROM %s l WHERE NOT EXISTS (SELECT 1 FROM jq_done d WHERE d.log_id = l.id))`, partName("jq_log", n))
		if err := s.conn.QueryRow(ctx, q).Scan(&blocked); err != nil {
			return dropped, err
		}
		if blocked {
			break
		}
		if _, err := s.conn.Exec(ctx, `UPDATE jq_state SET val = $1 WHERE name = 'retire_partition'`, n); err != nil {
			return dropped, err
		}
		if err := dropPartition(ctx, s.conn, n); err != nil {
			return dropped, err
		}
		dropped++
	}
	return dropped, nil
}

func collectInt64s(ctx context.Context, conn *pgx.Conn, sql string, args ...any) ([]int64, error) {
	rows, err := conn.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var v int64
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// Reset empties both engines and restarts their sequences. It is for tests and
// benchmarks (a fresh start per run); it destroys all queued jobs.
func Reset(ctx context.Context, conn *pgx.Conn, cfg Config) error {
	cfg = cfg.withDefaults()
	if err := finishPendingRetirement(ctx, conn); err != nil {
		return err
	}
	parts, err := listPartitions(ctx, conn)
	if err != nil {
		return err
	}
	for _, n := range parts {
		for _, parent := range logParents {
			if _, err := conn.Exec(ctx, fmt.Sprintf(`DROP TABLE IF EXISTS %s`, partName(parent, n))); err != nil {
				return err
			}
		}
	}
	for _, st := range []string{
		`TRUNCATE jq_jobs, jq_dead, jq_idem, jq_delayed, jq_tick`,
		`ALTER SEQUENCE jq_uid_seq RESTART`,
		`ALTER SEQUENCE jq_log_seq RESTART`,
		`UPDATE jq_state SET val = 0 WHERE name = 'sweep_from'`,
		`UPDATE jq_state SET ts = 'epoch' WHERE name = 'recover_ts'`,
		fmt.Sprintf(`INSERT INTO jq_state (name, val) VALUES ('partition_size', %d)
			ON CONFLICT (name) DO UPDATE SET val = EXCLUDED.val`, cfg.PartitionSize),
	} {
		if _, err := conn.Exec(ctx, st); err != nil {
			return fmt.Errorf("%s: %w", st, err)
		}
	}
	_, err = ensurePartitions(ctx, conn, cfg)
	return err
}

// ListPartitions returns the numbers of the existing log partitions, oldest first.
func ListPartitions(ctx context.Context, conn *pgx.Conn) ([]int64, error) {
	return listPartitions(ctx, conn)
}
