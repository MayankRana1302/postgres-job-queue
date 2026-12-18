package conformance

import (
	"context"
	"errors"
	"fmt"
	"time"

	"postgres-job-queue/internal/queue"
)

var checks = []check{
	{"basic: every job runs once with its own payload", checkBasic},
	{"delayed job waits for its delay", checkDelayed},
	{"idempotency key makes duplicates harmless", checkIdempotency},
	{"enqueue joins the caller's transaction", checkTx},
	{"retry uses exponential backoff", checkRetry},
	{"dead letter after max attempts", checkDead},
	{"permanent error skips retries", checkPermanent},
	{"handler panic is a failure, not a crash", checkPanic},
	{"8 workers, 400 jobs, no duplicates", checkConcurrent},
	{"lease expiry recovers an abandoned job", checkCrashRecovery},
	{"heartbeat keeps a long job's lease", checkHeartbeat},
	{"stale worker cannot finish a recovered job", checkStale},
	{"graceful shutdown finishes running job, claims no more", checkShutdown},
	{"worker survives connection loss", checkConnLoss},
	{"large backlog drains without slowing down", checkBacklog},
	{"late-committing enqueue is not starved", checkLateCommit},
	{"long enqueue transaction cannot be skipped (log engine)", checkLongEnqueue},
	{"late-visible expired lease is recovered (log engine)", checkLateLease},
	{"interrupted partition retirement resumes (log engine)", checkRetirementResume},
	{"old partitions are dropped (log engine)", checkRotation},
}

func checkBasic(ctx context.Context, r *rig) (string, error) {
	if err := r.reset(ctx, fast()); err != nil {
		return "", err
	}
	want := map[int64]string{}
	for i := 0; i < 20; i++ {
		p := fmt.Sprintf("payload-%d", i)
		res, err := r.enqueue(ctx, queue.EnqueueParams{Kind: "ok", Payload: []byte(p)})
		if err != nil {
			return "", err
		}
		want[res.UID] = p
	}
	r.startWorker(ctx, nil)
	if err := waitFor(ctx, 10*time.Second, "20 runs", func() (bool, error) { return r.totalRuns() >= 20, nil }); err != nil {
		return "", err
	}
	if err := r.drained(ctx, 5*time.Second); err != nil {
		return "", err
	}
	for uid, p := range want {
		runs := r.runsOf(uid)
		if len(runs) != 1 || runs[0].payload != p || runs[0].attempt != 1 {
			return "", fmt.Errorf("job %d: runs=%+v, want one run with payload %q", uid, runs, p)
		}
	}
	return "20/20 jobs ran exactly once", nil
}

func checkDelayed(ctx context.Context, r *rig) (string, error) {
	if err := r.reset(ctx, fast()); err != nil {
		return "", err
	}
	r.startWorker(ctx, nil)
	t0 := time.Now()
	late, err := r.enqueue(ctx, queue.EnqueueParams{Kind: "ok", Delay: time.Second})
	if err != nil {
		return "", err
	}
	now, err := r.enqueue(ctx, queue.EnqueueParams{Kind: "ok"})
	if err != nil {
		return "", err
	}
	if err := waitFor(ctx, 10*time.Second, "both jobs", func() (bool, error) {
		return len(r.runsOf(late.UID)) > 0 && len(r.runsOf(now.UID)) > 0, nil
	}); err != nil {
		return "", err
	}
	dNow, dLate := r.runsOf(now.UID)[0].at.Sub(t0), r.runsOf(late.UID)[0].at.Sub(t0)
	if dLate < 900*time.Millisecond {
		return "", fmt.Errorf("delayed job ran after %v, before its 1s delay", dLate)
	}
	if dLate > 4*time.Second || dNow > time.Second {
		return "", fmt.Errorf("too slow: delayed %v, immediate %v", dLate, dNow)
	}
	return fmt.Sprintf("immediate ran after %v, delayed (1s) after %v", dNow.Round(time.Millisecond), dLate.Round(time.Millisecond)), nil
}

func checkIdempotency(ctx context.Context, r *rig) (string, error) {
	if err := r.reset(ctx, fast()); err != nil {
		return "", err
	}
	var first queue.EnqueueResult
	dups := 0
	for i := 0; i < 5; i++ {
		res, err := r.enqueue(ctx, queue.EnqueueParams{Kind: "ok", IdempotencyKey: "order-42"})
		if err != nil {
			return "", err
		}
		if i == 0 {
			first = res
			if res.Duplicate {
				return "", errors.New("first enqueue reported as duplicate")
			}
		} else if res.Duplicate && res.UID == first.UID {
			dups++
		}
	}
	if dups != 4 {
		return "", fmt.Errorf("%d of 4 repeats were reported as duplicates of the first", dups)
	}
	r.startWorker(ctx, nil)
	if err := waitFor(ctx, 10*time.Second, "the job", func() (bool, error) { return r.totalRuns() >= 1, nil }); err != nil {
		return "", err
	}
	if err := r.drained(ctx, 5*time.Second); err != nil {
		return "", err
	}
	// Even after the job finished, the key is still remembered (until its TTL).
	again, err := r.enqueue(ctx, queue.EnqueueParams{Kind: "ok", IdempotencyKey: "order-42"})
	if err != nil || !again.Duplicate {
		return "", fmt.Errorf("key forgotten after completion: %+v %v", again, err)
	}
	other, err := r.enqueue(ctx, queue.EnqueueParams{Kind: "ok", IdempotencyKey: "order-43"})
	if err != nil || other.Duplicate {
		return "", fmt.Errorf("a different key was treated as a duplicate: %+v %v", other, err)
	}
	if err := waitFor(ctx, 10*time.Second, "second key's job", func() (bool, error) { return r.totalRuns() >= 2, nil }); err != nil {
		return "", err
	}
	_ = sleepCtx(ctx, 300*time.Millisecond)
	if n := r.totalRuns(); n != 2 {
		return "", fmt.Errorf("%d runs in total, want 2", n)
	}
	return "5 enqueues of one key -> 1 run; a new key -> its own run", nil
}

func checkTx(ctx context.Context, r *rig) (string, error) {
	if err := r.reset(ctx, fast()); err != nil {
		return "", err
	}
	r.startWorker(ctx, nil)
	rolled, err := r.admin.Begin(ctx)
	if err != nil {
		return "", err
	}
	res, err := r.store.Enqueue(ctx, rolled, queue.EnqueueParams{Kind: "ok", Payload: []byte("rolled back")})
	if err != nil {
		return "", err
	}
	if err := rolled.Rollback(ctx); err != nil {
		return "", err
	}
	if err := sleepCtx(ctx, 600*time.Millisecond); err != nil {
		return "", err
	}
	if n := len(r.runsOf(res.UID)); n != 0 {
		return "", fmt.Errorf("a rolled-back enqueue ran %d times", n)
	}
	committed, err := r.admin.Begin(ctx)
	if err != nil {
		return "", err
	}
	res, err = r.store.Enqueue(ctx, committed, queue.EnqueueParams{Kind: "ok", Payload: []byte("committed")})
	if err != nil {
		return "", err
	}
	if err := sleepCtx(ctx, 300*time.Millisecond); err != nil {
		return "", err
	}
	if n := len(r.runsOf(res.UID)); n != 0 {
		return "", errors.New("a job ran before its transaction committed")
	}
	if err := committed.Commit(ctx); err != nil {
		return "", err
	}
	if err := waitFor(ctx, 5*time.Second, "committed job", func() (bool, error) { return len(r.runsOf(res.UID)) == 1, nil }); err != nil {
		return "", err
	}
	return "rolled back -> never ran; committed -> ran once, only after commit", nil
}

func checkRetry(ctx context.Context, r *rig) (string, error) {
	cfg := fast() // backoff 200ms, 400ms (no jitter)
	if err := r.reset(ctx, cfg); err != nil {
		return "", err
	}
	res, err := r.enqueue(ctx, queue.EnqueueParams{Kind: "flaky2"})
	if err != nil {
		return "", err
	}
	r.startWorker(ctx, func(c *queue.WorkerConfig) { c.Concurrency = 1 })
	if err := waitFor(ctx, 15*time.Second, "3 attempts", func() (bool, error) {
		v := r.runsOf(res.UID)
		return len(v) >= 3 && v[2].done, nil
	}); err != nil {
		return "", err
	}
	v := r.runsOf(res.UID)
	g1, g2 := v[1].at.Sub(v[0].at), v[2].at.Sub(v[1].at)
	if g1 < 180*time.Millisecond || g2 < 380*time.Millisecond {
		return "", fmt.Errorf("retried too early: gaps %v and %v, want >= 200ms and >= 400ms", g1, g2)
	}
	if g1 > 3*time.Second || g2 > 4*time.Second {
		return "", fmt.Errorf("retried too late: gaps %v and %v", g1, g2)
	}
	if err := r.drained(ctx, 5*time.Second); err != nil {
		return "", err
	}
	if n, _, _, _ := r.deadRows(ctx); n != 0 {
		return "", errors.New("a job that eventually succeeded was dead-lettered")
	}
	return fmt.Sprintf("3 attempts; gaps %v and %v (backoff 200ms then 400ms)", g1.Round(time.Millisecond), g2.Round(time.Millisecond)), nil
}

func checkDead(ctx context.Context, r *rig) (string, error) {
	if err := r.reset(ctx, fast()); err != nil {
		return "", err
	}
	res, err := r.enqueue(ctx, queue.EnqueueParams{Kind: "boom", MaxAttempts: 3})
	if err != nil {
		return "", err
	}
	r.startWorker(ctx, nil)
	if err := waitFor(ctx, 15*time.Second, "dead letter", func() (bool, error) {
		n, _, _, err := r.deadRows(ctx)
		return n == 1, err
	}); err != nil {
		return "", err
	}
	_ = sleepCtx(ctx, 800*time.Millisecond) // a 4th run would show up here
	_, attempts, lastErr, _ := r.deadRows(ctx)
	if n := len(r.runsOf(res.UID)); n != 3 || attempts != 3 {
		return "", fmt.Errorf("ran %d times, dead row says %d attempts; want 3 and 3", n, attempts)
	}
	if lastErr != "boom" {
		return "", fmt.Errorf("last_error = %q, want boom", lastErr)
	}
	if err := r.drained(ctx, 3*time.Second); err != nil {
		return "", err
	}
	return "3 attempts, then one jq_dead row with last_error \"boom\"", nil
}

func checkPermanent(ctx context.Context, r *rig) (string, error) {
	if err := r.reset(ctx, fast()); err != nil {
		return "", err
	}
	res, err := r.enqueue(ctx, queue.EnqueueParams{Kind: "perm", MaxAttempts: 5})
	if err != nil {
		return "", err
	}
	// A kind with no handler is also permanent.
	if _, err := r.enqueue(ctx, queue.EnqueueParams{Kind: "nobody-handles-this", MaxAttempts: 5}); err != nil {
		return "", err
	}
	r.startWorker(ctx, nil)
	if err := waitFor(ctx, 10*time.Second, "2 dead letters", func() (bool, error) {
		n, _, _, err := r.deadRows(ctx)
		return n == 2, err
	}); err != nil {
		return "", err
	}
	if n := len(r.runsOf(res.UID)); n != 1 {
		return "", fmt.Errorf("permanent failure ran %d times, want 1", n)
	}
	return "permanent error and unknown kind -> dead after 1 attempt", nil
}

func checkPanic(ctx context.Context, r *rig) (string, error) {
	if err := r.reset(ctx, fast()); err != nil {
		return "", err
	}
	res, err := r.enqueue(ctx, queue.EnqueueParams{Kind: "panic1"})
	if err != nil {
		return "", err
	}
	next, err := r.enqueue(ctx, queue.EnqueueParams{Kind: "ok"})
	if err != nil {
		return "", err
	}
	r.startWorker(ctx, func(c *queue.WorkerConfig) { c.Concurrency = 1 })
	if err := waitFor(ctx, 10*time.Second, "retry after panic", func() (bool, error) {
		v := r.runsOf(res.UID)
		return len(v) == 2 && v[1].done && len(r.runsOf(next.UID)) == 1, nil
	}); err != nil {
		return "", err
	}
	return "panic on attempt 1 -> retried and succeeded; the same worker kept going", nil
}

func checkConcurrent(ctx context.Context, r *rig) (string, error) {
	if err := r.reset(ctx, fast()); err != nil {
		return "", err
	}
	const n = 400
	want := map[int64]bool{}
	for i := 0; i < n; i++ {
		res, err := r.enqueue(ctx, queue.EnqueueParams{Kind: "ok"})
		if err != nil {
			return "", err
		}
		want[res.UID] = true
	}
	t0 := time.Now()
	r.startWorker(ctx, func(c *queue.WorkerConfig) { c.Concurrency = 8 })
	if err := waitFor(ctx, 30*time.Second, "400 runs", func() (bool, error) { return r.totalRuns() >= n, nil }); err != nil {
		return "", err
	}
	took := time.Since(t0)
	_ = sleepCtx(ctx, 300*time.Millisecond)
	if err := r.drained(ctx, 5*time.Second); err != nil {
		return "", err
	}
	for uid := range want {
		if c := len(r.runsOf(uid)); c != 1 {
			return "", fmt.Errorf("job %d ran %d times", uid, c)
		}
	}
	if total := r.totalRuns(); total != n {
		return "", fmt.Errorf("%d runs for %d jobs", total, n)
	}
	return fmt.Sprintf("%d jobs, each exactly once, in %v", n, took.Round(time.Millisecond)), nil
}

// claimAndAbandon claims one job on its own connection and then does nothing,
// like a worker process that was killed right after claiming.
func (r *rig) claimAndAbandon(ctx context.Context, lease time.Duration) (*queue.Job, queue.Store, error) {
	conn, err := dbConnect(ctx, r.env.DSN, "jqtest-doomed")
	if err != nil {
		return nil, nil, err
	}
	st, err := queue.New(r.env.Engine, conn, r.cfg)
	if err != nil {
		return nil, nil, err
	}
	var job *queue.Job
	if err := waitFor(ctx, 5*time.Second, "claimable job", func() (bool, error) {
		var err error
		job, err = st.Claim(ctx, "doomed-worker", lease)
		return job != nil, err
	}); err != nil {
		return nil, nil, err
	}
	return job, st, nil
}

func checkCrashRecovery(ctx context.Context, r *rig) (string, error) {
	if err := r.reset(ctx, fast()); err != nil {
		return "", err
	}
	res, err := r.enqueue(ctx, queue.EnqueueParams{Kind: "ok"})
	if err != nil {
		return "", err
	}
	t0 := time.Now()
	if _, _, err := r.claimAndAbandon(ctx, 600*time.Millisecond); err != nil {
		return "", err
	}
	r.startWorker(ctx, nil)
	if err := waitFor(ctx, 15*time.Second, "recovered run", func() (bool, error) { return len(r.runsOf(res.UID)) == 1, nil }); err != nil {
		return "", err
	}
	v := r.runsOf(res.UID)[0]
	if v.attempt != 2 {
		return "", fmt.Errorf("recovered job ran as attempt %d, want 2", v.attempt)
	}
	if err := r.drained(ctx, 5*time.Second); err != nil {
		return "", err
	}
	return fmt.Sprintf("abandoned claim (600ms lease) re-ran as attempt 2 after %v", v.at.Sub(t0).Round(time.Millisecond)), nil
}

func checkHeartbeat(ctx context.Context, r *rig) (string, error) {
	if err := r.reset(ctx, fast()); err != nil {
		return "", err
	}
	res, err := r.enqueue(ctx, queue.EnqueueParams{Kind: "slow", Payload: []byte("2500")})
	if err != nil {
		return "", err
	}
	r.startWorker(ctx, func(c *queue.WorkerConfig) {
		c.Lease, c.Heartbeat, c.Concurrency = 600*time.Millisecond, 200*time.Millisecond, 2
	})
	if err := waitFor(ctx, 15*time.Second, "slow job", func() (bool, error) {
		v := r.runsOf(res.UID)
		return len(v) > 0 && v[len(v)-1].done, nil
	}); err != nil {
		return "", err
	}
	if err := r.drained(ctx, 5*time.Second); err != nil {
		return "", err
	}
	if n := len(r.runsOf(res.UID)); n != 1 {
		return "", fmt.Errorf("a 2.5s job with a 0.6s lease ran %d times; the heartbeat did not hold the lease", n)
	}
	return "2.5s job, 0.6s lease: one run, lease held by heartbeats", nil
}

func checkStale(ctx context.Context, r *rig) (string, error) {
	if err := r.reset(ctx, fast()); err != nil {
		return "", err
	}
	res, err := r.enqueue(ctx, queue.EnqueueParams{Kind: "ok"})
	if err != nil {
		return "", err
	}
	stale, st, err := r.claimAndAbandon(ctx, 400*time.Millisecond)
	if err != nil {
		return "", err
	}
	r.startWorker(ctx, nil)
	if err := waitFor(ctx, 15*time.Second, "recovered run", func() (bool, error) { return len(r.runsOf(res.UID)) == 1, nil }); err != nil {
		return "", err
	}
	ok, err := st.Complete(ctx, stale)
	if err != nil {
		return "", err
	}
	if ok {
		return "", errors.New("the stale worker's Complete was accepted")
	}
	out, err := st.Fail(ctx, stale, errors.New("late"), time.Second)
	if err != nil || out != queue.OutcomeLost {
		return "", fmt.Errorf("the stale worker's Fail gave %v, %v; want lost", out, err)
	}
	return "stale Complete and Fail were both rejected as lost", nil
}

func checkShutdown(ctx context.Context, r *rig) (string, error) {
	if err := r.reset(ctx, fast()); err != nil {
		return "", err
	}
	res, err := r.enqueue(ctx, queue.EnqueueParams{Kind: "slow", Payload: []byte("1500")})
	if err != nil {
		return "", err
	}
	stop := r.startWorker(ctx, func(c *queue.WorkerConfig) { c.Concurrency = 1 })
	if err := waitFor(ctx, 5*time.Second, "job start", func() (bool, error) { return len(r.runsOf(res.UID)) == 1, nil }); err != nil {
		return "", err
	}
	// Enqueue a second job, then stop. The running job must finish; the
	// second must not be claimed.
	second, err := r.enqueue(ctx, queue.EnqueueParams{Kind: "ok"})
	if err != nil {
		return "", err
	}
	took := stop()
	v := r.runsOf(res.UID)
	if len(v) != 1 || !v[0].done {
		return "", fmt.Errorf("running job did not finish before shutdown: %+v", v)
	}
	if took < 500*time.Millisecond {
		return "", fmt.Errorf("shutdown took only %v: it did not wait for the job", took)
	}
	if n := len(r.runsOf(second.UID)); n != 0 {
		return "", errors.New("a job was claimed after shutdown began")
	}
	c, err := r.store.Counts(ctx)
	if err != nil {
		return "", err
	}
	if c.Ready != 1 || c.Running != 0 {
		return "", fmt.Errorf("after shutdown: ready=%d running=%d, want 1 and 0", c.Ready, c.Running)
	}
	return fmt.Sprintf("shutdown waited %v for the running job; the next job stayed queued", took.Round(time.Millisecond)), nil
}

func checkConnLoss(ctx context.Context, r *rig) (string, error) {
	if err := r.reset(ctx, fast()); err != nil {
		return "", err
	}
	slow, err := r.enqueue(ctx, queue.EnqueueParams{Kind: "slow", Payload: []byte("1500")})
	if err != nil {
		return "", err
	}
	uids := []int64{slow.UID}
	for i := 0; i < 30; i++ {
		res, err := r.enqueue(ctx, queue.EnqueueParams{Kind: "ok"})
		if err != nil {
			return "", err
		}
		uids = append(uids, res.UID)
	}
	r.startWorker(ctx, func(c *queue.WorkerConfig) { c.Concurrency = 2; c.Lease = time.Second })
	if err := waitFor(ctx, 5*time.Second, "slow job start", func() (bool, error) { return len(r.runsOf(slow.UID)) > 0, nil }); err != nil {
		return "", err
	}
	var killed int
	if err := r.admin.QueryRow(ctx, `SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity
		WHERE application_name LIKE 'jqtest-worker%'`).Scan(&killed); err != nil {
		return "", err
	}
	if err := waitFor(ctx, 30*time.Second, "all jobs after reconnect", func() (bool, error) {
		for _, uid := range uids {
			if len(r.runsOf(uid)) == 0 {
				return false, nil
			}
		}
		c, err := r.store.Counts(ctx)
		return c.Ready == 0 && c.Delayed == 0 && c.Running == 0, err
	}); err != nil {
		return "", err
	}
	n, _, _, _ := r.deadRows(ctx)
	if n != 0 {
		return "", fmt.Errorf("%d jobs were dead-lettered by the connection loss", n)
	}
	return fmt.Sprintf("killed %d worker connections mid-job; all %d jobs finished (slow job ran %d times)", killed, len(uids), len(r.runsOf(slow.UID))), nil
}

func checkLateCommit(ctx context.Context, r *rig) (string, error) {
	if err := r.reset(ctx, fast()); err != nil {
		return "", err
	}
	// tx A inserts a job but does not commit yet. A later job commits and is
	// processed first, so the workers move past A's id. Then A commits.
	txA, err := r.admin.Begin(ctx)
	if err != nil {
		return "", err
	}
	defer txA.Rollback(context.WithoutCancel(ctx))
	a, err := r.store.Enqueue(ctx, txA, queue.EnqueueParams{Kind: "ok", Payload: []byte("late")})
	if err != nil {
		return "", err
	}
	other, err := dbConnect(ctx, r.env.DSN, "jqtest-producer2")
	if err != nil {
		return "", err
	}
	defer other.Close(ctx)
	st2, _ := queue.New(r.env.Engine, other, r.cfg)
	b, err := st2.Enqueue(ctx, other, queue.EnqueueParams{Kind: "ok", Payload: []byte("early")})
	if err != nil {
		return "", err
	}
	r.startWorker(ctx, nil)
	if err := waitFor(ctx, 5*time.Second, "the committed job", func() (bool, error) { return len(r.runsOf(b.UID)) == 1, nil }); err != nil {
		return "", err
	}
	if err := txA.Commit(ctx); err != nil {
		return "", err
	}
	t0 := time.Now()
	if err := waitFor(ctx, 20*time.Second, "the late-committed job", func() (bool, error) { return len(r.runsOf(a.UID)) == 1, nil }); err != nil {
		return "", err
	}
	return fmt.Sprintf("job committed after a later one still ran, %v after its commit", time.Since(t0).Round(time.Millisecond)), nil
}

// Keep an enqueue transaction open until maintenance has had time to advance
// the old time-only watermark. The committed newer job must not hide the first.
func checkLongEnqueue(ctx context.Context, r *rig) (string, error) {
	if r.env.Engine != "log" {
		return "not applicable to the row engine", nil
	}
	cfg := fast()
	if err := r.reset(ctx, cfg); err != nil {
		return "", err
	}
	conn, err := dbConnect(ctx, r.env.DSN, "jqtest-long-enqueue")
	if err != nil {
		return "", err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	tx, err := conn.Begin(ctx)
	if err != nil {
		return "", err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	a, err := r.store.Enqueue(ctx, tx, queue.EnqueueParams{Kind: "ok"})
	if err != nil {
		return "", err
	}
	var aID int64
	if err := tx.QueryRow(ctx, `SELECT id FROM jq_log WHERE job_uid = $1`, a.UID).Scan(&aID); err != nil {
		return "", err
	}
	b, err := r.enqueue(ctx, queue.EnqueueParams{Kind: "ok"})
	if err != nil {
		return "", err
	}
	j, err := r.store.Claim(ctx, "test", time.Minute)
	if err != nil || j == nil || j.UID != b.UID {
		return "", fmt.Errorf("newer job not claimed: %v %v", j, err)
	}
	if ok, err := r.store.Complete(ctx, j); err != nil || !ok {
		return "", fmt.Errorf("newer job not completed: %v %v", ok, err)
	}
	if _, err := r.store.Maintain(ctx); err != nil {
		return "", err
	}
	if err := sleepCtx(ctx, cfg.Grace+200*time.Millisecond); err != nil {
		return "", err
	}
	if _, err := r.store.Maintain(ctx); err != nil {
		return "", err
	}
	var from int64
	if err := r.admin.QueryRow(ctx, `SELECT val FROM jq_state WHERE name = 'sweep_from'`).Scan(&from); err != nil {
		return "", err
	}
	if from >= aID {
		return "", fmt.Errorf("watermark %d passed uncommitted id %d", from, aID)
	}
	if err := tx.Commit(ctx); err != nil {
		return "", err
	}
	if err := waitFor(ctx, 10*time.Second, "swept late job", func() (bool, error) {
		if _, err := r.store.Maintain(ctx); err != nil {
			return false, err
		}
		j, err := r.store.Claim(ctx, "test", time.Minute)
		if err != nil || j == nil {
			return false, err
		}
		if j.UID != a.UID || j.Attempt != 1 {
			return false, fmt.Errorf("unexpected late job: %+v", j)
		}
		ok, err := r.store.Complete(ctx, j)
		return ok, err
	}); err != nil {
		return "", err
	}
	if err := r.drained(ctx, 2*time.Second); err != nil {
		return "", err
	}
	return "watermark stayed behind the open transaction; both jobs completed", nil
}

func checkLateLease(ctx context.Context, r *rig) (string, error) {
	if r.env.Engine != "log" {
		return "not applicable to the row engine", nil
	}
	if err := r.reset(ctx, fast()); err != nil {
		return "", err
	}
	a, err := r.enqueue(ctx, queue.EnqueueParams{Kind: "ok"})
	if err != nil {
		return "", err
	}
	var id int64
	if err := r.admin.QueryRow(ctx, `SELECT id FROM jq_log WHERE job_uid = $1`, a.UID).Scan(&id); err != nil {
		return "", err
	}
	conn, err := dbConnect(ctx, r.env.DSN, "jqtest-late-lease")
	if err != nil {
		return "", err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	tx, err := conn.Begin(ctx)
	if err != nil {
		return "", err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if _, err := tx.Exec(ctx, `INSERT INTO jq_claim (log_id, worker) VALUES ($1, 'abandoned')`, id); err != nil {
		return "", err
	}
	var deadline time.Time
	if err := tx.QueryRow(ctx, `INSERT INTO jq_lease (log_id, lease_until) VALUES ($1, jq_lease_deadline(0.1)) RETURNING lease_until`, id).Scan(&deadline); err != nil {
		return "", err
	}
	if err := sleepCtx(ctx, 300*time.Millisecond); err != nil {
		return "", err
	}
	if _, err := r.store.Maintain(ctx); err != nil {
		return "", err
	}
	var from time.Time
	if err := r.admin.QueryRow(ctx, `SELECT ts FROM jq_state WHERE name = 'recover_ts'`).Scan(&from); err != nil {
		return "", err
	}
	if !from.Before(deadline) {
		return "", fmt.Errorf("recovery watermark %v passed invisible lease %v", from, deadline)
	}
	if err := tx.Commit(ctx); err != nil {
		return "", err
	}
	rep, err := r.store.Maintain(ctx)
	if err != nil || rep.Recovered != 1 {
		return "", fmt.Errorf("late-visible lease not recovered: %+v %v", rep, err)
	}
	r.startWorker(ctx, nil)
	if err := waitFor(ctx, 10*time.Second, "retried job", func() (bool, error) {
		return len(r.runsOf(a.UID)) == 1, nil
	}); err != nil {
		return "", err
	}
	if runs := r.runsOf(a.UID); runs[0].attempt != 2 {
		return "", fmt.Errorf("expected attempt 2, got %+v", runs)
	}
	if err := r.drained(ctx, 5*time.Second); err != nil {
		return "", err
	}
	return "expired lease committed late and was recovered on the next pass", nil
}

// Simulate a process stopping after the first of the four child tables was
// removed. Its successor must finish retirement before starting a new pass.
func checkRetirementResume(ctx context.Context, r *rig) (string, error) {
	if r.env.Engine != "log" {
		return "not applicable to the row engine", nil
	}
	cfg := fast()
	cfg.PartitionSize = 2
	if err := r.reset(ctx, cfg); err != nil {
		return "", err
	}
	for i := 0; i < 2; i++ {
		if _, err := r.enqueue(ctx, queue.EnqueueParams{Kind: "ok"}); err != nil {
			return "", err
		}
	}
	for i := 0; i < 2; i++ {
		j, err := r.store.Claim(ctx, "test", time.Minute)
		if err != nil || j == nil {
			return "", fmt.Errorf("claim before retirement: %v %v", j, err)
		}
		if ok, err := r.store.Complete(ctx, j); err != nil || !ok {
			return "", fmt.Errorf("complete before retirement: %v %v", ok, err)
		}
	}
	for _, sql := range []string{
		"UPDATE jq_state SET val = 0 WHERE name = 'retire_partition'",
		"ALTER TABLE jq_log DETACH PARTITION jq_log_p0 CONCURRENTLY",
		"DROP TABLE jq_log_p0",
	} {
		if _, err := r.admin.Exec(ctx, sql); err != nil {
			return "", err
		}
	}
	if _, err := r.store.Maintain(ctx); err != nil {
		return "", err
	}
	for _, name := range []string{"jq_log_p0", "jq_claim_p0", "jq_lease_p0", "jq_done_p0"} {
		var exists bool
		if err := r.admin.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", name).Scan(&exists); err != nil {
			return "", err
		}
		if exists {
			return "", fmt.Errorf("retired table %s still exists", name)
		}
	}
	var pending int64
	if err := r.admin.QueryRow(ctx, "SELECT val FROM jq_state WHERE name = 'retire_partition'").Scan(&pending); err != nil {
		return "", err
	}
	if pending != -1 {
		return "", fmt.Errorf("retirement marker still set: %d", pending)
	}
	return "next maintenance pass removed all remaining child tables", nil
}

func checkRotation(ctx context.Context, r *rig) (string, error) {
	if r.env.Engine != "log" {
		return "not applicable to the row engine", nil
	}
	cfg := fast()
	cfg.PartitionSize = 50
	if err := r.reset(ctx, cfg); err != nil {
		return "", err
	}
	r.startWorker(ctx, func(c *queue.WorkerConfig) { c.Concurrency = 4 })
	const n = 400
	for i := 0; i < n; i++ {
		if _, err := r.enqueue(ctx, queue.EnqueueParams{Kind: "ok"}); err != nil {
			return "", err
		}
	}
	if err := waitFor(ctx, 30*time.Second, "all runs", func() (bool, error) { return r.totalRuns() >= n, nil }); err != nil {
		return "", err
	}
	var parts []int64
	if err := waitFor(ctx, 30*time.Second, "old partitions to be dropped", func() (bool, error) {
		var err error
		parts, err = queue.ListPartitions(ctx, r.admin)
		return err == nil && len(parts) > 0 && parts[0] >= 4, err
	}); err != nil {
		return "", fmt.Errorf("%w (partitions now: %v)", err, parts)
	}
	return fmt.Sprintf("%d jobs through 50-id partitions; oldest remaining partition is now p%d (%d partitions exist)", n, parts[0], len(parts)), nil
}

// checkBacklog queues many jobs before any worker exists, then drains them.
// A claim whose cost grows with the backlog would make the second half of the
// drain much slower than the first.
func checkBacklog(ctx context.Context, r *rig) (string, error) {
	if err := r.reset(ctx, fast()); err != nil {
		return "", err
	}
	const n = 20000
	if _, err := r.admin.Exec(ctx, "SELECT 1"); err != nil {
		return "", err
	}
	for i := 0; i < n; i++ {
		if _, err := r.enqueue(ctx, queue.EnqueueParams{Kind: "ok"}); err != nil {
			return "", err
		}
	}
	start := time.Now()
	r.startWorker(ctx, func(c *queue.WorkerConfig) { c.Concurrency = 4 })
	if err := waitFor(ctx, 60*time.Second, "half the backlog", func() (bool, error) { return r.totalRuns() >= n/2, nil }); err != nil {
		return "", err
	}
	first := time.Since(start)
	if err := waitFor(ctx, 60*time.Second, "the rest", func() (bool, error) { return r.totalRuns() >= n, nil }); err != nil {
		return "", err
	}
	second := time.Since(start) - first
	if second > first*3/2+time.Second {
		return "", fmt.Errorf("first half took %v, second half %v: claim cost grows with backlog", first, second)
	}
	return fmt.Sprintf("%d queued jobs drained: first half %v, second half %v", n, first.Round(time.Millisecond), second.Round(time.Millisecond)), nil
}
